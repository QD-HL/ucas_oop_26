package ripple.server.core;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.socket.nio.NioSocketChannel;
import org.junit.Test;
import ripple.common.entity.NodeMetadata;
import ripple.common.tcp.MessageType;
import ripple.server.core.overlay.StarOverlay;
import ripple.server.tcp.NettyServer;
import ripple.server.tcp.decoder.AckRequestDecoder;
import ripple.server.tcp.message.AckRequest;

import java.io.DataInputStream;
import java.net.InetSocketAddress;
import java.util.*;
import static org.junit.Assert.*;

public class AckReplayTest {
    // No bind/connect. Count writes at the transport boundary; never feed them back.
    static class Sink extends NioSocketChannel {
        int sends;
        @Override public InetSocketAddress localAddress() { return new InetSocketAddress("127.0.0.1",50182); }
        @Override public InetSocketAddress remoteAddress() { return new InetSocketAddress("127.0.0.1",3002); }
        @Override public ChannelFuture writeAndFlush(Object msg) {
            assertTrue(msg instanceof AckRequest);
            sends++;
            return null;
        }
    }

    @Test public void replayAfterSourceRecordExpired() throws Exception {
        Node node = new Node(2,new StarOverlay(),":memory:","127.0.0.1");
        Sink sink = new Sink();
        node.setNodeList(Collections.singletonList(new NodeMetadata(2,"127.0.0.1",3002)));
        node.setApiServer(new NettyServer(node,"127.0.0.1",3002) {
            @Override public Channel findChannel(String address, int port) {
                assertEquals(3002,port);
                return sink;
            }
        });
        Set<UUID> requests = new HashSet<>(), messages = new HashSet<>();
        AckRequestDecoder decoder = new AckRequestDecoder();
        try (DataInputStream in = new DataInputStream(getClass().getResourceAsStream("/late-ack.bin"))) {
            for (int i=0; i<892; i++) {
                byte[] bytes = new byte[35];
                in.readFully(bytes);
                ByteBuf buf = Unpooled.wrappedBuffer(bytes);
                try {
                    MessageType type = MessageType.get(buf.readByte());
                    assertEquals(MessageType.ACK_REQUEST,type);
                    AckRequest a = (AckRequest)decoder.decode(buf,type);
                    assertFalse(buf.isReadable());
                    requests.add(a.getUuid());
                    messages.add(a.getMessageUuid());
                    assertEquals(2,a.getSourceId());
                    assertEquals(3,a.getNodeId());
                    node.getTracker().recordAck(a.getMessageUuid(),a.getSourceId(),a.getNodeId());
                } finally { buf.release(); }
            }
            assertEquals(-1,in.read());
            assertEquals(892,requests.size());
            assertEquals(1,messages.size());
            System.out.println("Replay: 892 ACK inputs, self-directed writes = "+sink.sends);
            assertEquals(0,sink.sends);
        } finally {
            sink.unsafe().closeForcibly();
            node.getExecutorService().shutdownNow();
            node.getStorage().close();
        }
    }
}
