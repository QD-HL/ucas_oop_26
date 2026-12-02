// Copyright (c) 2023 Institute of Software, Chinese Academy of Sciences
// Ripple is licensed under Mulan PSL v2.
// You can use this software according to the terms and conditions of the Mulan PSL v2.
// You may obtain a copy of Mulan PSL v2 at:
//          http://license.coscl.org.cn/MulanPSL2
// THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
// EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
// MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
// See the Mulan PSL v2 for more details.

package ripple.server.tcp;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.Test;
import ripple.common.tcp.MessageType;
import ripple.server.tcp.decoder.AckRequestDecoder;
import ripple.server.tcp.encoder.AckRequestEncoder;
import ripple.server.tcp.message.AckRequest;

import java.util.UUID;

import static org.junit.Assert.assertEquals;

/**
 * Round-trip and wire-size tests for server-side {@link AckRequest}.
 */
public class AckRequestCodecTest {

    @Test
    public void ackRequestRoundTripAndWireSize() {
        AckRequest req = new AckRequest();
        UUID uuid = UUID.fromString("12345678-1234-5678-1234-567812345678");
        UUID msgUuid = UUID.fromString("87654321-4321-8765-4321-876543218765");
        req.setUuid(uuid);
        req.setMessageUuid(msgUuid);
        req.setSourceId(1);
        req.setNodeId(2);

        ByteBuf buf = Unpooled.buffer();
        new AckRequestEncoder().encode(req, buf);
        // type(1) + uuid(16) + messageUuid(16) + sourceId(1) + nodeId(1) = 35B
        assertEquals(35, buf.readableBytes());

        assertEquals(MessageType.ACK_REQUEST.getValue(), buf.readByte());
        AckRequest decoded = (AckRequest) new AckRequestDecoder().decode(buf, MessageType.ACK_REQUEST);
        assertEquals(0, buf.readableBytes());
        assertEquals(uuid, decoded.getUuid());
        assertEquals(msgUuid, decoded.getMessageUuid());
        assertEquals(1, decoded.getSourceId());
        assertEquals(2, decoded.getNodeId());
        buf.release();
    }

    @Test
    public void ackRequestHandlesNegativeIdsViaZigZag() {
        AckRequest req = new AckRequest();
        req.setUuid(new UUID(0L, 0L));
        req.setMessageUuid(new UUID(-1L, -1L));
        req.setSourceId(-1);
        req.setNodeId(-42);

        ByteBuf buf = Unpooled.buffer();
        new AckRequestEncoder().encode(req, buf);
        assertEquals(MessageType.ACK_REQUEST.getValue(), buf.readByte());
        AckRequest decoded = (AckRequest) new AckRequestDecoder().decode(buf, MessageType.ACK_REQUEST);
        assertEquals(0, buf.readableBytes());
        assertEquals(-1, decoded.getSourceId());
        assertEquals(-42, decoded.getNodeId());
        buf.release();
    }
}
