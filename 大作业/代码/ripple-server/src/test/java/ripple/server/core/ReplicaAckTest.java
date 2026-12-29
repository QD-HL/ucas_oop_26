package ripple.server.core;

import io.netty.channel.Channel;
import org.junit.*;
import io.netty.channel.embedded.EmbeddedChannel;
import ripple.common.tcp.message.*;
import ripple.server.tcp.handler.SyncResponseHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import ripple.common.entity.*;
import ripple.server.core.overlay.StarOverlay;
import ripple.server.tcp.NettyServer;
import java.util.*;
import static org.junit.Assert.*;

public class ReplicaAckTest {
    private Node node;
    private UpdateMessage first;
    private int lookups;

    @Before public void setup() {
        StarOverlay overlay = new StarOverlay();
        node = new Node(2, overlay, ":memory:", "127.0.0.1");
        node.setNodeList(Arrays.asList(new NodeMetadata(2,"127.0.0.1",3002),
                new NodeMetadata(3,"127.0.0.1",3003)));
        overlay.buildOverlay(node.getNodeList());
        node.setApiServer(new NettyServer(node,"127.0.0.1",3002) {
            @Override public Channel findChannel(String address, int port) {
                lookups++;
                if (port == 3002) fail("late ACK routed to source itself");
                return null;
            }
        });
        node.getStorage().getItemService().newItem("app","key");
        first = add(1);
    }
    private UpdateMessage add(int version) {
        UpdateMessage msg = new UpdateMessage("app","key","v"+version,new Date(version*1000L),2);
        msg.setFromId(2);
        assertEquals(ripple.common.storage.ReplicaStorage.Write.INSERTED,
                ((ripple.common.storage.ReplicaStorage) node.getStorage()).accept(msg, node.getTracker().targetsFor(msg), null));
        return msg;
    }
    @After public void close() {
        node.getExecutorService().shutdownNow();
        node.getStorage().close();
    }
    @Test public void lateAckAfterRealRecycling() {
        UUID id = first.getUuid();
        assertNotNull(node.getStorage().getAckService().getAck(id));
        node.getTracker().recordAck(id,2,3); // Only complete messages are now eligible.
        add(2); add(3); add(4);
        node.getStorage().getMessageService().findMessages("app","key");
        assertNull(node.getStorage().getAckService().getAck(id));
        node.getTracker().recordAck(id,2,3);
        assertEquals(0,lookups);
    }

    @Test public void waitForActualPeerAndMatchAttempt() {
        EmbeddedChannel peer = new EmbeddedChannel(new ChannelInboundHandlerAdapter() {
            @Override public void channelRead(ChannelHandlerContext ctx, Object msg) {
                new SyncResponseHandler(node).handle(ctx,(SyncResponse)msg);
            }
        });
        EmbeddedChannel other = new EmbeddedChannel();
        Tracker tracker = node.getTracker();
        for (Result result : new Result[]{Result.SUCCESS, Result.DUPLICATED}) {
            UpdateMessage msg = add(10 + result.ordinal());
            tracker.sendSync(peer,msg,3);
            SyncRequest sent = peer.readOutbound();
            tracker.retrySending(msg.getUuid());
            tracker.sendSync(peer,msg,3);
            assertNull(peer.readOutbound());
            assertEquals(msg.getUuid(),sent.getMessageUuid());
            assertEquals(2,sent.getFromId());
            assertTrue(tracker.getNodesToRetry(msg.getUuid()).contains(3));
            SyncResponse response = new SyncResponse();
            response.setResult(result);
            response.setUuid(UUID.randomUUID());
            peer.writeInbound(response);
            response.setUuid(sent.getUuid());
            tracker.onSyncResponse(other,response);
            assertTrue(tracker.getNodesToRetry(msg.getUuid()).contains(3));
            peer.writeInbound(response);
            peer.writeInbound(response);
            assertTrue(tracker.getNodesToRetry(msg.getUuid()).isEmpty());
        }
        peer.finishAndReleaseAll();
        other.finishAndReleaseAll();
    }

    @Test public void disconnectedSourceAndUnknownAck() {
        node.getTracker().recordAck(first.getUuid(),2,99);
        assertFalse(node.getStorage().getAckService().getAck(first.getUuid()).getAckNodes().contains(99));
        node.getTracker().recordAck(UUID.randomUUID(),3,2);
        assertEquals(1,lookups);
    }

    @Test public void failedWriteAllowsFreshAttempt() {
        EmbeddedChannel closed = new EmbeddedChannel();
        closed.close();
        Tracker tracker = node.getTracker();
        tracker.sendSync(closed,first,3);
        closed.runPendingTasks();
        assertTrue(tracker.getNodesToRetry(first.getUuid()).contains(3));
        EmbeddedChannel next = new EmbeddedChannel();
        tracker.sendSync(next,first,3);
        assertNotNull(next.readOutbound());
        next.finishAndReleaseAll();
        closed.finishAndReleaseAll();
    }

    private SyncResponse response(SyncRequest sent, Result result) {
        SyncResponse reply = new SyncResponse();
        reply.setUuid(sent.getUuid());
        reply.setResult(result);
        return reply;
    }

    @Test public void timeoutOldResponseAndNegativeReplyNeverAdvanceProgress() {
        Tracker tracker = node.getTracker();
        EmbeddedChannel channel = new EmbeddedChannel();
        channel.freezeTime();
        try {
            tracker.sendSync(channel, first, 3);
            SyncRequest expired = channel.readOutbound();
            channel.advanceTimeBy(11, java.util.concurrent.TimeUnit.SECONDS);
            channel.runScheduledPendingTasks();
            tracker.sendSync(channel, first, 3);
            SyncRequest current = channel.readOutbound();
            assertNotNull(current);
            tracker.onSyncResponse(channel, response(expired, Result.SUCCESS));
            assertEquals(Collections.singleton(3), tracker.getNodesToRetry(first.getUuid()));
            tracker.onSyncResponse(channel, response(current, Result.FAILED));
            assertEquals(Collections.singleton(3), tracker.getNodesToRetry(first.getUuid()));
            tracker.sendSync(channel, first, 3);
            SyncRequest last = channel.readOutbound();
            tracker.onSyncResponse(channel, response(last, Result.DUPLICATED));
            assertTrue(tracker.getNodesToRetry(first.getUuid()).isEmpty());
        } finally { channel.finishAndReleaseAll(); }
    }

    @Test public void closedConnectionDoesNotBlockReconnectedAttempt() {
        Tracker tracker = node.getTracker();
        EmbeddedChannel old = new EmbeddedChannel(), next = new EmbeddedChannel();
        try {
            tracker.sendSync(old, first, 3);
            SyncRequest abandoned = old.readOutbound();
            tracker.disconnected(old);
            tracker.sendSync(next, first, 3);
            SyncRequest active = next.readOutbound();
            assertNotNull(active);
            tracker.onSyncResponse(old, response(abandoned, Result.SUCCESS));
            assertEquals(Collections.singleton(3), tracker.getNodesToRetry(first.getUuid()));
            tracker.onSyncResponse(next, response(active, Result.SUCCESS));
            assertTrue(tracker.getNodesToRetry(first.getUuid()).isEmpty());
        } finally {
            old.finishAndReleaseAll();
            next.finishAndReleaseAll();
        }
    }

    @Test public void receiverFailureMustNotBeAcknowledgedOrNotified() throws Exception {
        java.sql.Connection db = ((ripple.common.storage.sqlite.SqliteStorage)node.getStorage()).getConnection();
        UpdateMessage remote = new UpdateMessage("app","other","value",new Date(),3);
        remote.setFromId(3);
        node.getHealthManager().init();
        java.util.concurrent.atomic.AtomicInteger notifications = new java.util.concurrent.atomic.AtomicInteger();
        node.getSubscription().put(new Item("app","other"), Collections.emptySet());
        node.setClientDispatcher((clients, message) -> { notifications.incrementAndGet(); return true; });
        try (java.sql.Statement statement = db.createStatement()) {
            statement.execute("CREATE TRIGGER stop_rx BEFORE INSERT ON message BEGIN SELECT RAISE(ABORT,'test'); END");
            assertEquals(Result.FAILED, node.propagateMessage(remote));
            assertNull(node.get("app","other"));
            assertEquals(0, notifications.get());
            statement.execute("DROP TRIGGER stop_rx");
            assertEquals(Result.SUCCESS, node.propagateMessage(remote));
            assertEquals(Result.DUPLICATED, node.propagateMessage(remote));
            assertEquals(1, notifications.get());
        }
    }

    @Test public void rejectUnrecoverableSourceWritesBeforeCommit() {
        assertFalse(node.incrementalUpdate("app","key",UUID.randomUUID(),Constants.ATOMIC_OPERATION_ADD_ENTRY,"x"));
        assertFalse(node.put("app","large",new String(new char[1024 * 1024]).replace('\0','x')));
        assertNull(node.get("app","large"));
        assertEquals(1, node.getStorage().getAckService().getAllAcks().size());
    }
}
