package ripple.common.storage.sqlite;

import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.sqlite.Function;
import ripple.common.entity.*;
import ripple.common.resolver.LastWriteWinsResolver;
import ripple.common.storage.ReplicaStorage.Write;

import java.io.File;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;
import static org.junit.Assert.*;

/** Exercises the same file-backed connection and SQLite triggers as a server node. */
public class SqliteRecoveryTest {
    @Rule public TemporaryFolder dir = new TemporaryFolder();
    private static final List<Integer> ALL = Arrays.asList(1, 2, 3);
    private String path;
    private SqliteStorage db;

    private static UpdateMessage full(long v) {
        return new UpdateMessage("app", "key", "v" + v, new java.util.Date(v), 1);
    }

    private int count(String table) throws Exception {
        try (Statement s = db.getConnection().createStatement();
             ResultSet rs = s.executeQuery("SELECT count(*) FROM " + table)) {
            assertTrue(rs.next());
            return rs.getInt(1);
        }
    }

    private void restart() {
        db.close();
        db = new SqliteStorage(path, 3);
    }

    @Before public void setup() throws Exception {
        path = dir.newFile("server.db").getAbsolutePath();
        db = new SqliteStorage(path, 3);
    }

    @After public void close() { db.close(); }

    @Test public void abortBetweenMessageAndAckRollsBackEverything() throws Exception {
        try (Statement s = db.getConnection().createStatement()) {
            s.execute("CREATE TRIGGER stop_ack BEFORE INSERT ON ack BEGIN SELECT RAISE(ABORT,'test'); END");
            assertEquals(Write.REJECTED, db.accept(full(1), ALL, null));
            assertEquals(0, count("message"));
            assertEquals(0, count("item"));
            assertEquals(0, count("retired"));
            assertTrue(db.getConnection().getAutoCommit());
            s.execute("DROP TRIGGER stop_ack");
            assertEquals(Write.INSERTED, db.accept(full(2), ALL, null));
        }
    }

    // Only called in an isolated child JVM. No close(), finally or shutdown hook.
    public static void main(String[] args) throws Exception {
        if (args.length != 2 || !"child".equals(args[0])) throw new IllegalArgumentException();
        SqliteStorage child = new SqliteStorage(args[1], 3);
        Function.create(child.getConnection(), "crash_here", new Function() {
            protected void xFunc() { Runtime.getRuntime().halt(37); }
        });
        child.getConnection().createStatement().execute(
                "CREATE TEMP TRIGGER crash BEFORE INSERT ON ack BEGIN SELECT crash_here(); END");
        child.accept(full(7), ALL, null);
        throw new AssertionError("trigger did not run");
    }

    @Test public void actualJvmHaltBeforeAckInsertLeavesNoOrphan() throws Exception {
        UpdateMessage previous = full(1);
        assertEquals(Write.INSERTED, db.accept(previous, ALL, null));
        db.close();
        Process child = new ProcessBuilder(new File(System.getProperty("java.home"), "bin/java").getPath(),
                "-cp", System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
                getClass().getName(), "child", path).inheritIO().start();
        try {
            assertTrue(child.waitFor(20, TimeUnit.SECONDS));
            assertEquals(37, child.exitValue());
        } finally { if (child.isAlive()) child.destroyForcibly(); }
        restart();
        assertEquals(1, count("message"));
        assertEquals(1, count("ack"));
        assertNotNull(db.getAckService().getAck(previous.getUuid()));
    }

    @Test public void pendingVersionsSurviveReadsAndReopenThenRecycleOnceComplete() throws Exception {
        List<UpdateMessage> all = new ArrayList<>();
        for (int i = 1; i <= 12; i++) {
            UpdateMessage m = full(i);
            all.add(m);
            assertEquals(Write.INSERTED, db.accept(m, ALL, null));
            assertTrue(db.getAckService().recordAck(m.getUuid(), 2));
        }
        assertEquals(3, db.getMessageService().findMessages("app","key").size());
        assertFalse(db.getAckService().removeAck(all.get(0).getUuid()));
        restart();
        assertEquals(12, count("message"));
        for (UpdateMessage m : all) {
            assertEquals(new HashSet<>(Arrays.asList(1,2)), db.getAckService().getAck(m.getUuid()).getAckNodes());
            assertTrue(db.getAckService().recordAck(m.getUuid(), 3));
        }
        db.getRecycleStrategy().recycle("app","key");
        assertEquals(3, count("message"));
        assertEquals(3, count("ack"));
        assertEquals(9, count("retired"));
        restart();
        assertEquals(Write.ALREADY_COMMITTED, db.accept(all.get(0), ALL, null));
        assertEquals(3, count("message"));
    }

    @Test public void racesProduceOneCommitAndNoLostAcknowledgements() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(8);
        UpdateMessage m = full(1);
        try {
            List<Callable<Write>> writers = Collections.nCopies(32, () -> db.accept(m, ALL, null));
            int inserted = 0;
            for (Future<Write> future : pool.invokeAll(writers)) {
                Write w = future.get();
                assertNotEquals(Write.REJECTED, w);
                if (w == Write.INSERTED) inserted++;
            }
            assertEquals(1, inserted);
            List<Callable<Boolean>> voters = new ArrayList<>();
            for (int i = 0; i < 32; i++) {
                int peer = 2 + i % 2;
                voters.add(() -> db.getAckService().recordAck(m.getUuid(), peer));
            }
            for (Future<Boolean> f : pool.invokeAll(voters)) assertTrue(f.get());
            restart();
            assertEquals(new HashSet<>(ALL), db.getAckService().getAck(m.getUuid()).getAckNodes());
        } finally { pool.shutdownNow(); }
    }

    @Test public void dependencyAndDeltaCommitTogetherEvenAfterBaseCollection() throws Exception {
        UpdateMessage base = full(1);
        for (int i = 1; i <= 5; i++) {
            assertEquals(Write.INSERTED, db.accept(i == 1 ? base : full(i), null, null));
        }
        assertFalse(db.getMessageService().exist(base.getUuid()));
        IncrementalUpdateMessage delta = new IncrementalUpdateMessage("app","key",base.getUuid(),
                Constants.ATOMIC_OPERATION_ADD_ENTRY,"+ok",new java.util.Date(6),1);
        assertEquals(Write.REJECTED, db.accept(delta, null, null));
        assertEquals(Write.REJECTED, db.accept(delta, null, full(2)));
        assertEquals(Write.INSERTED, db.accept(delta, null, base));
        restart();
        Item item = db.getItemService().getItem("app","key");
        new LastWriteWinsResolver().merge(item, db.getMessageService().findMessages("app","key"));
        assertEquals("v1+ok", item.getValue());
        assertEquals(Write.ALREADY_COMMITTED, db.accept(delta, null, null));
        assertEquals(Write.ALREADY_COMMITTED, db.accept(base, null, null));
    }

    @Test public void equalTimesAndLargeGapsGiveIdenticalWinnerInEitherOrder() throws Exception {
        List<AbstractMessage> ms = new ArrayList<>();
        ms.add(full(1));
        for (int i = 0; i < 6; i++) ms.add(full(5000000000L));
        for (AbstractMessage m : ms) assertEquals(Write.INSERTED, db.accept(m, null, null));
        List<AbstractMessage> recent = db.getMessageService().findMessages("app", "key");
        assertEquals(3, recent.size());
        String max = ms.stream().skip(1).map(m -> m.getUuid().toString()).max(String::compareTo).get();
        assertTrue(recent.stream().anyMatch(m -> m.getUuid().toString().equals(max)));
        for (AbstractMessage m : ms) ((UpdateMessage) m).setValue(m.getUuid().toString());
        Item item = new Item("app", "key");
        for (int k = 0; k < 2; k++) {
            new LastWriteWinsResolver().merge(item, ms);
            assertEquals(max, item.getValue());
            Collections.reverse(ms);
        }
    }
}
