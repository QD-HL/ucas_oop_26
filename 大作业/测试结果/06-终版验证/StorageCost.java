package validation;

import java.nio.file.*;
import java.sql.*;
import java.util.*;
import ripple.common.entity.*;
import ripple.common.storage.sqlite.SqliteStorage;
import ripple.common.tcp.message.Result;
import ripple.server.core.Node;
import ripple.server.core.overlay.StarOverlay;

/**
 * Fixed offline workload, no listeners or sockets. Node accepts real writes;
 * the test injects peer confirmations explicitly. Page counters are SQLite's,
 * not estimates of bytes written to physical storage.
 */
public final class StorageCost {
    static long scalar(Connection db, String sql) throws Exception {
        try (Statement s=db.createStatement(); ResultSet rs=s.executeQuery(sql)) {
            if (!rs.next()) throw new AssertionError(sql);
            return rs.getLong(1);
        }
    }

    static void measure(Node node, String version, int n, boolean done) throws Exception {
        var store = (SqliteStorage) node.getStorage();
        var db = store.getConnection();
        String value = node.getWithValue("app","key").getValue();
        if (!value.startsWith(n + ":")) throw new AssertionError("latest");
        int visible = store.getMessageService().findMessages("app","key").size();
        long pending = store.getAckService().getAllAcks().stream()
                .filter(a -> !a.getAckNodes().containsAll(a.getNodeList())).count();
        long live = scalar(db, "SELECT count(*) FROM message");
        long retired = version.equals("final") ? scalar(db,"SELECT count(*) FROM retired") : 0;
        long page = scalar(db, "PRAGMA page_size");
        long free = scalar(db, "PRAGMA freelist_count");
        long size = Files.size(Path.of(store.getLocation()));
        System.out.printf(Locale.ROOT,"%s,%d,%s,%d,%d,%d,%d,%d,%d,%d%n",
                version,n,done?"complete":"offline",visible,live,pending,retired,size,page,free);
        if (visible != 3 || (done && (live != 3 || pending != 0))) throw new AssertionError("GC");
        if (version.equals("final") && (live+retired != n || (!done && pending != n)))
            throw new AssertionError("lost work");
    }

    public static void main(String[] args) throws Exception {
        var overlay = new StarOverlay();
        var node = new Node(1,overlay,"offline.db","127.0.0.1");
        var peers = new ArrayList<NodeMetadata>();
        for (int i=1; i<=3; i++) peers.add(new NodeMetadata(i,"127.0.0.1",4300+i));
        node.setNodeList(peers);
        overlay.buildOverlay(peers);
        node.getHealthManager().init(); // all false
        System.out.println("version,writes,phase,visible,live,pending,retired,file_B,page_B,free_pages");
        try {
            for (int n=1; n<=500; n++) {
                String text = (n + ":" + "x".repeat(1024)).substring(0,1024);
                var message = new UpdateMessage("app","key",text,new java.util.Date(n),1);
                message.setFromId(1);
                if (node.propagateMessage(message) != Result.SUCCESS) throw new AssertionError("accept");
                node.getTracker().recordAck(message.getUuid(),1,2);
                if (n==3 || n==50 || n==200 || n==500) measure(node,args[0],n,false);
            }
            for (Ack a:node.getStorage().getAckService().getAllAcks())
                node.getTracker().recordAck(a.getMessageUuid(),1,3);
            measure(node,args[0],500,true);
        } finally {
            node.getExecutorService().shutdownNow();
            node.getStorage().close();
        }
    }
}
