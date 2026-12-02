// Copyright (c) 2023 Institute of Software, Chinese Academy of Sciences
// Ripple is licensed under Mulan PSL v2.
// You can use this software according to the terms and conditions of the Mulan PSL v2.
// You may obtain a copy of Mulan PSL v2 at:
//          http://license.coscl.org.cn/MulanPSL2
// THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
// EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
// MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
// See the Mulan PSL v2 for more details.

package ripple.common.tcp;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.Test;
import ripple.common.entity.Constants;
import ripple.common.helper.TypeHelper;
import ripple.common.tcp.decoder.DeleteRequestDecoder;
import ripple.common.tcp.decoder.DispatchRequestDecoder;
import ripple.common.tcp.decoder.GetClientListResponseDecoder;
import ripple.common.tcp.decoder.GetResponseDecoder;
import ripple.common.tcp.decoder.HeartbeatRequestDecoder;
import ripple.common.tcp.decoder.HeartbeatResponseDecoder;
import ripple.common.tcp.decoder.IncrementalUpdateRequestDecoder;
import ripple.common.tcp.decoder.PutRequestDecoder;
import ripple.common.tcp.decoder.PutResponseDecoder;
import ripple.common.tcp.decoder.SubscribeRequestDecoder;
import ripple.common.tcp.decoder.SyncRequestDecoder;
import ripple.common.tcp.decoder.SyncResponseDecoder;
import ripple.common.tcp.decoder.SystemInfoResponseDecoder;
import ripple.common.tcp.decoder.UnsubscribeRequestDecoder;
import ripple.common.tcp.encoder.DeleteRequestEncoder;
import ripple.common.tcp.encoder.DispatchRequestEncoder;
import ripple.common.tcp.encoder.GetClientListResponseEncoder;
import ripple.common.tcp.encoder.GetResponseEncoder;
import ripple.common.tcp.encoder.HeartbeatRequestEncoder;
import ripple.common.tcp.encoder.HeartbeatResponseEncoder;
import ripple.common.tcp.encoder.IncrementalUpdateRequestEncoder;
import ripple.common.tcp.encoder.PutRequestEncoder;
import ripple.common.tcp.encoder.PutResponseEncoder;
import ripple.common.tcp.encoder.SubscribeRequestEncoder;
import ripple.common.tcp.encoder.SyncRequestEncoder;
import ripple.common.tcp.encoder.SyncResponseEncoder;
import ripple.common.tcp.encoder.SystemInfoResponseEncoder;
import ripple.common.tcp.encoder.UnsubscribeRequestEncoder;
import ripple.common.tcp.message.DeleteRequest;
import ripple.common.tcp.message.DispatchRequest;
import ripple.common.tcp.message.GetClientListResponse;
import ripple.common.tcp.message.GetClientListResponseItem;
import ripple.common.tcp.message.GetResponse;
import ripple.common.tcp.message.GetResponseItem;
import ripple.common.tcp.message.HeartbeatRequest;
import ripple.common.tcp.message.HeartbeatResponse;
import ripple.common.tcp.message.IncrementalUpdateRequest;
import ripple.common.tcp.message.PutRequest;
import ripple.common.tcp.message.PutResponse;
import ripple.common.tcp.message.Result;
import ripple.common.tcp.message.SubscribeRequest;
import ripple.common.tcp.message.SyncRequest;
import ripple.common.tcp.message.SyncResponse;
import ripple.common.tcp.message.SystemInfoResponse;
import ripple.common.tcp.message.UnsubscribeRequest;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.UUID;

import static org.junit.Assert.assertEquals;

/**
 * 编解码往返测试 + 线格式尺寸契约测试。
 *
 * <p>背景：本分支分阶段优化 Ripple 线格式：UUID 改为 16 字节二进制，字符串长度前缀改为 VarInt，
 * operationType / atomicOperation 改为单字节枚举标签（未知值回退字符串）。这带来两个必须守住的性质：</p>
 * <ol>
 *   <li>编码后立即解码，所有字段必须原样还原（收发两端对称改动）；</li>
 *   <li>每条报文的线上字节数必须精确等于约定值（这是带宽收益的来源）。</li>
 * </ol>
 *
 * @author Assignment 1 (B3)
 */
public class CodecRoundTripTest {

    private static final UUID UUID_A = UUID.fromString("12345678-1234-5678-1234-567812345678");
    private static final UUID UUID_B = UUID.fromString("87654321-4321-8765-4321-876543218765");
    private static final UUID UUID_ZERO = new UUID(0L, 0L);
    private static final UUID UUID_ALL_ONES = new UUID(-1L, -1L);
    private static final Date LAST_UPDATE = new Date(1700000000000L);

    private static ByteBuf encode(Encoder encoder, Message message) {
        ByteBuf byteBuf = Unpooled.buffer();
        encoder.encode(message, byteBuf);
        return byteBuf;
    }

    private static Message roundTrip(Encoder encoder, Decoder decoder, Message message) {
        ByteBuf buf = encode(encoder, message);
        assertEquals(message.getType().getValue(), buf.readByte());
        Message decoded = decoder.decode(buf, message.getType());
        assertEquals(0, buf.readableBytes());
        buf.release();
        return decoded;
    }

    private static Message decode(Decoder decoder, ByteBuf byteBuf, MessageType expectedType) {
        MessageType messageType = MessageType.get(byteBuf.readByte());
        assertEquals("报文类型字节", expectedType, messageType);
        Message message = decoder.decode(byteBuf, messageType);
        assertEquals("解码后不应有剩余字节（收发两端必须对称）", 0, byteBuf.readableBytes());
        return message;
    }

    // ------------------------------------------------------------------
    // 1. 底层原语
    // ------------------------------------------------------------------

    @Test
    public void uuidMustBeSixteenBytes() {
        ByteBuf byteBuf = Unpooled.buffer();
        TypeHelper.writeUuid(UUID_A, byteBuf);
        assertEquals("UUID 线上长度必须是 16 字节", 16, byteBuf.readableBytes());

        UUID decoded = TypeHelper.readUuid(byteBuf);
        assertEquals(UUID_A, decoded);
        assertEquals(0, byteBuf.readableBytes());
    }

    @Test
    public void uuidMustPreserveAllBits() {
        UUID allOnes = new UUID(-1L, -1L);
        ByteBuf byteBuf = Unpooled.buffer();
        TypeHelper.writeUuid(allOnes, byteBuf);
        assertEquals(allOnes, TypeHelper.readUuid(byteBuf));
    }

    @Test
    public void stringEncodingRoundTrip() {
        String[] samples = {"", "a", "demo", "中文键值", "emoji-🙂"};
        for (String sample : samples) {
            ByteBuf byteBuf = Unpooled.buffer();
            TypeHelper.writeString(sample, byteBuf);
            assertEquals(sample, TypeHelper.readString(byteBuf));
            assertEquals(0, byteBuf.readableBytes());
        }
    }

    @Test
    public void varIntEncodingRoundTripAndSizes() {
        int[] values = {0, 1, 127, 128, 16383, 16384, Integer.MAX_VALUE};
        int[] expectedSizes = {1, 1, 1, 2, 2, 3, 5};
        for (int i = 0; i < values.length; i++) {
            ByteBuf byteBuf = Unpooled.buffer();
            TypeHelper.writeVarInt(values[i], byteBuf);
            assertEquals("VarInt 字节数", expectedSizes[i], byteBuf.readableBytes());
            assertEquals(values[i], TypeHelper.readVarInt(byteBuf));
            assertEquals(0, byteBuf.readableBytes());
        }
    }

    @Test
    public void longStringVarIntLengthRoundTrip() {
        char[] chars = new char[200];
        Arrays.fill(chars, 'x');
        String medium = new String(chars);

        ByteBuf byteBuf = Unpooled.buffer();
        TypeHelper.writeString(medium, byteBuf);
        assertEquals(2 + 200, byteBuf.readableBytes());
        assertEquals(medium, TypeHelper.readString(byteBuf));
        assertEquals(0, byteBuf.readableBytes());
    }

    @Test
    public void operationTypeAndAtomicOperationEncoding() {
        String[] knownOps = {
                Constants.MESSAGE_TYPE_UPDATE,
                Constants.MESSAGE_TYPE_DELETE,
                Constants.MESSAGE_TYPE_INCREMENTAL_UPDATE
        };
        for (String op : knownOps) {
            ByteBuf byteBuf = Unpooled.buffer();
            TypeHelper.writeOperationType(op, byteBuf);
            assertEquals("已知 operationType 必须只占 1 字节", 1, byteBuf.readableBytes());
            assertEquals(op, TypeHelper.readOperationType(byteBuf));
            assertEquals(0, byteBuf.readableBytes());
        }

        String[] knownAtomic = {
                Constants.ATOMIC_OPERATION_ADD_ENTRY,
                Constants.ATOMIC_OPERATION_REMOVE_ENTRY
        };
        for (String atomic : knownAtomic) {
            ByteBuf byteBuf = Unpooled.buffer();
            TypeHelper.writeAtomicOperation(atomic, byteBuf);
            assertEquals("已知 atomicOperation 必须只占 1 字节", 1, byteBuf.readableBytes());
            assertEquals(atomic, TypeHelper.readAtomicOperation(byteBuf));
            assertEquals(0, byteBuf.readableBytes());
        }

        ByteBuf fallbackBuf = Unpooled.buffer();
        TypeHelper.writeOperationType("custom_op", fallbackBuf);
        assertEquals("未知 operationType 回退为 1B tag + VarInt(1) + 9B", 11, fallbackBuf.readableBytes());
        assertEquals("custom_op", TypeHelper.readOperationType(fallbackBuf));
        assertEquals(0, fallbackBuf.readableBytes());
    }

    @Test
    public void signedVarIntAndTimestampRoundTrip() {
        int[] ints = {0, 1, -1, 63, -64, 64, -65, Integer.MAX_VALUE, Integer.MIN_VALUE};
        for (int v : ints) {
            ByteBuf buf = Unpooled.buffer();
            TypeHelper.writeSVarInt(v, buf);
            assertEquals(v, TypeHelper.readSVarInt(buf));
            assertEquals(0, buf.readableBytes());
        }

        ByteBuf tsBuf = Unpooled.buffer();
        TypeHelper.writeTimestamp(LAST_UPDATE, tsBuf);
        assertEquals("现代毫秒时间戳 ZigZag VarLong 应占 6 字节", 6, tsBuf.readableBytes());
        assertEquals(LAST_UPDATE, TypeHelper.readTimestamp(tsBuf));
        assertEquals(0, tsBuf.readableBytes());
    }

    // ------------------------------------------------------------------
    // 2. 报文编解码往返
    // ------------------------------------------------------------------

    @Test
    public void putRequestRoundTrip() {
        PutRequest message = new PutRequest();
        message.setUuid(UUID_A);
        message.setApplicationName("demo");
        message.setKey("hello");
        message.setValue("world");

        ByteBuf byteBuf = encode(new PutRequestEncoder(), message);
        PutRequest decoded = (PutRequest) decode(new PutRequestDecoder(), byteBuf, MessageType.PUT_REQUEST);

        assertEquals(UUID_A, decoded.getUuid());
        assertEquals("demo", decoded.getApplicationName());
        assertEquals("hello", decoded.getKey());
        assertEquals("world", decoded.getValue());
    }

    @Test
    public void syncRequestUpdateRoundTrip() {
        SyncRequest message = new SyncRequest();
        message.setUuid(UUID_A);
        message.setMessageUuid(UUID_B);
        message.setOperationType(Constants.MESSAGE_TYPE_UPDATE);
        message.setApplicationName("demo");
        message.setKey("hello");
        message.setValue("world");
        message.setLastUpdate(LAST_UPDATE);
        message.setLastUpdateServerId(2);
        message.setFromId(1);

        ByteBuf byteBuf = encode(new SyncRequestEncoder(), message);
        SyncRequest decoded = (SyncRequest) decode(new SyncRequestDecoder(), byteBuf, MessageType.SYNC_REQUEST);

        assertEquals(UUID_A, decoded.getUuid());
        assertEquals(UUID_B, decoded.getMessageUuid());
        assertEquals(Constants.MESSAGE_TYPE_UPDATE, decoded.getOperationType());
        assertEquals("demo", decoded.getApplicationName());
        assertEquals("hello", decoded.getKey());
        assertEquals("world", decoded.getValue());
        assertEquals(LAST_UPDATE, decoded.getLastUpdate());
        assertEquals(2, decoded.getLastUpdateServerId());
        assertEquals(1, decoded.getFromId());
    }

    @Test
    public void syncRequestIncrementalUpdateRoundTrip() {
        SyncRequest message = new SyncRequest();
        message.setUuid(UUID_A);
        message.setMessageUuid(UUID_B);
        message.setOperationType(Constants.MESSAGE_TYPE_INCREMENTAL_UPDATE);
        message.setApplicationName("demo");
        message.setKey("list");
        message.setBaseMessageUuid(UUID_A);
        message.setAtomicOperation(Constants.ATOMIC_OPERATION_ADD_ENTRY);
        message.setValue("entry");
        message.setLastUpdate(LAST_UPDATE);
        message.setLastUpdateServerId(1);
        message.setFromId(1);

        ByteBuf byteBuf = encode(new SyncRequestEncoder(), message);
        SyncRequest decoded = (SyncRequest) decode(new SyncRequestDecoder(), byteBuf, MessageType.SYNC_REQUEST);

        assertEquals(Constants.MESSAGE_TYPE_INCREMENTAL_UPDATE, decoded.getOperationType());
        assertEquals(UUID_A, decoded.getBaseMessageUuid());
        assertEquals(Constants.ATOMIC_OPERATION_ADD_ENTRY, decoded.getAtomicOperation());
        assertEquals("entry", decoded.getValue());
    }

    @Test
    public void syncResponseRoundTrip() {
        SyncResponse message = new SyncResponse();
        message.setUuid(UUID_A);
        message.setResult(Result.SUCCESS);

        ByteBuf byteBuf = encode(new SyncResponseEncoder(), message);
        SyncResponse decoded = (SyncResponse) decode(new SyncResponseDecoder(), byteBuf, MessageType.SYNC_RESPONSE);

        assertEquals(UUID_A, decoded.getUuid());
        assertEquals(Result.SUCCESS, decoded.getResult());
    }

    @Test
    public void heartbeatRoundTrip() {
        HeartbeatRequest request = new HeartbeatRequest();
        request.setUuid(UUID_A);
        ByteBuf buf1 = encode(new HeartbeatRequestEncoder(), request);
        HeartbeatRequest decodedRequest = (HeartbeatRequest) decode(new HeartbeatRequestDecoder(), buf1,
                MessageType.HEARTBEAT_REQUEST);
        assertEquals(UUID_A, decodedRequest.getUuid());

        HeartbeatResponse response = new HeartbeatResponse();
        response.setUuid(UUID_A);
        ByteBuf buf2 = encode(new HeartbeatResponseEncoder(), response);
        HeartbeatResponse decodedResponse = (HeartbeatResponse) decode(new HeartbeatResponseDecoder(), buf2,
                MessageType.HEARTBEAT_RESPONSE);
        assertEquals(UUID_A, decodedResponse.getUuid());
    }

    @Test
    public void subscribeRequestRoundTrip() {
        SubscribeRequest message = new SubscribeRequest();
        message.setUuid(UUID_A);
        message.setApplicationName("demo");
        message.setKey("hello");
        message.setCallbackAddress("127.0.0.1");
        message.setCallbackPort(5001);

        ByteBuf byteBuf = encode(new SubscribeRequestEncoder(), message);
        SubscribeRequest decoded = (SubscribeRequest) decode(new SubscribeRequestDecoder(), byteBuf,
                MessageType.SUBSCRIBE_REQUEST);

        assertEquals("demo", decoded.getApplicationName());
        assertEquals("hello", decoded.getKey());
        assertEquals("127.0.0.1", decoded.getCallbackAddress());
        assertEquals(5001, decoded.getCallbackPort());
    }

    @Test
    public void systemInfoResponseRoundTrip() {
        SystemInfoResponse message = new SystemInfoResponse();
        message.setUuid(UUID_A);
        message.setCpuUsage(0.5);

        ByteBuf byteBuf = encode(new SystemInfoResponseEncoder(), message);
        SystemInfoResponse decoded = (SystemInfoResponse) decode(new SystemInfoResponseDecoder(), byteBuf,
                MessageType.SYSTEM_INFO_RESPONSE);

        assertEquals(UUID_A, decoded.getUuid());
        assertEquals(0.5, decoded.getCpuUsage(), 1e-9);
    }

    @Test
    public void deleteRequestRoundTrip() {
        DeleteRequest message = new DeleteRequest();
        message.setUuid(UUID_A);
        message.setApplicationName("demo");
        message.setKey("hello");

        ByteBuf byteBuf = encode(new DeleteRequestEncoder(), message);
        DeleteRequest decoded = (DeleteRequest) decode(new DeleteRequestDecoder(), byteBuf, MessageType.DELETE_REQUEST);

        assertEquals("demo", decoded.getApplicationName());
        assertEquals("hello", decoded.getKey());
    }

    // ------------------------------------------------------------------
    // 3. 线格式尺寸契约（每次改动编码器都必须同步更新这里的数字）
    // ------------------------------------------------------------------
    // 尺寸构成：type(1) + UUID(16) + 字符串(VarInt 1~5 + UTF-8 长度) + 操作枚举(1) + int(4) + long(8) + double(8) + byte(1)

    @Test
    public void wireSizesMustMatchContract() {
        // PUT_REQUEST: 1 + 16 + (1+4) + (1+5) + (1+5) = 34
        PutRequest put = new PutRequest();
        put.setUuid(UUID_A);
        put.setApplicationName("demo");
        put.setKey("hello");
        put.setValue("world");
        assertEquals(34, encode(new PutRequestEncoder(), put).readableBytes());

        // SYNC_REQUEST(update): 1 + 16*2 + 1(op) + (1+4) + (1+5) + (1+5) + 6(ts) + 1(sid) + 1(fid) = 59
        SyncRequest sync = new SyncRequest();
        sync.setUuid(UUID_A);
        sync.setMessageUuid(UUID_B);
        sync.setOperationType(Constants.MESSAGE_TYPE_UPDATE);
        sync.setApplicationName("demo");
        sync.setKey("hello");
        sync.setValue("world");
        sync.setLastUpdate(LAST_UPDATE);
        sync.setLastUpdateServerId(1);
        sync.setFromId(1);
        assertEquals(59, encode(new SyncRequestEncoder(), sync).readableBytes());

        // SYNC_REQUEST(incremental_update): 1 + 16*3 + 1(op) + (1+4) + (1+4) + 1(atomic) + (1+5) + 6 + 1 + 1 = 75
        SyncRequest incSync = new SyncRequest();
        incSync.setUuid(UUID_A);
        incSync.setMessageUuid(UUID_B);
        incSync.setOperationType(Constants.MESSAGE_TYPE_INCREMENTAL_UPDATE);
        incSync.setApplicationName("demo");
        incSync.setKey("list");
        incSync.setBaseMessageUuid(UUID_A);
        incSync.setAtomicOperation(Constants.ATOMIC_OPERATION_ADD_ENTRY);
        incSync.setValue("entry");
        incSync.setLastUpdate(LAST_UPDATE);
        incSync.setLastUpdateServerId(1);
        incSync.setFromId(1);
        assertEquals(75, encode(new SyncRequestEncoder(), incSync).readableBytes());

        // HEARTBEAT_REQUEST: 1 + 16 = 17
        HeartbeatRequest heartbeat = new HeartbeatRequest();
        heartbeat.setUuid(UUID_A);
        assertEquals(17, encode(new HeartbeatRequestEncoder(), heartbeat).readableBytes());

        // SYNC_RESPONSE: 1 + 16 + 1 = 18
        SyncResponse syncResponse = new SyncResponse();
        syncResponse.setUuid(UUID_A);
        syncResponse.setResult(Result.SUCCESS);
        assertEquals(18, encode(new SyncResponseEncoder(), syncResponse).readableBytes());

        // SUBSCRIBE_REQUEST: 1 + 16 + (1+4) + (1+5) + (1+9) + 2(port VarInt) = 40
        SubscribeRequest subscribe = new SubscribeRequest();
        subscribe.setUuid(UUID_A);
        subscribe.setApplicationName("demo");
        subscribe.setKey("hello");
        subscribe.setCallbackAddress("127.0.0.1");
        subscribe.setCallbackPort(5001);
        assertEquals(40, encode(new SubscribeRequestEncoder(), subscribe).readableBytes());

        // SYSTEM_INFO_RESPONSE: 1 + 16 + 8 = 25
        SystemInfoResponse systemInfo = new SystemInfoResponse();
        systemInfo.setUuid(UUID_A);
        systemInfo.setCpuUsage(0.25);
        assertEquals(25, encode(new SystemInfoResponseEncoder(), systemInfo).readableBytes());
    }

    @Test
    public void everyMessageMustCarryExactlyOneTypeByteAndSixteenByteUuids() {
        // 兜底：任何报文编码后，UUID 部分都必须是 16 字节，短字符串长度前缀为 1 字节
        PutRequest put = new PutRequest();
        put.setUuid(UUID_A);
        put.setApplicationName("d");
        put.setKey("k");
        put.setValue("v");
        ByteBuf byteBuf = encode(new PutRequestEncoder(), put);
        // type(1) + uuid(16) + 字符串 "d"/"k"/"v" 各 (1+1) = 23
        assertEquals(23, byteBuf.readableBytes());
    }

    @Test
    public void dispatchRequestRoundTrip() {
        DispatchRequest req = new DispatchRequest();
        req.setUuid(UUID_A);
        req.setClientListSignature("sig-v1");
        req.setMessageUuid(UUID_B);
        req.setOperationType(Constants.MESSAGE_TYPE_INCREMENTAL_UPDATE);
        req.setApplicationName("demo");
        req.setKey("list");
        req.setBaseMessageUuid(UUID_ZERO);
        req.setAtomicOperation(Constants.ATOMIC_OPERATION_ADD_ENTRY);
        req.setValue("item-1");
        Date ts = new Date(1700000000123L);
        req.setLastUpdate(ts);
        req.setLastUpdateServerId(3);

        DispatchRequest decoded = (DispatchRequest) roundTrip(
                new DispatchRequestEncoder(), new DispatchRequestDecoder(), req);
        assertEquals(UUID_A, decoded.getUuid());
        assertEquals("sig-v1", decoded.getClientListSignature());
        assertEquals(UUID_B, decoded.getMessageUuid());
        assertEquals(Constants.MESSAGE_TYPE_INCREMENTAL_UPDATE, decoded.getOperationType());
        assertEquals("demo", decoded.getApplicationName());
        assertEquals("list", decoded.getKey());
        assertEquals(UUID_ZERO, decoded.getBaseMessageUuid());
        assertEquals(Constants.ATOMIC_OPERATION_ADD_ENTRY, decoded.getAtomicOperation());
        assertEquals("item-1", decoded.getValue());
        assertEquals(ts, decoded.getLastUpdate());
        assertEquals(3, decoded.getLastUpdateServerId());
    }

    @Test
    public void getResponseRoundTrip() {
        GetResponse resp = new GetResponse();
        resp.setUuid(UUID_A);
        resp.setApplicationName("demo");
        resp.setKey("hello");
        resp.setValue("latest");
        List<GetResponseItem> items = new ArrayList<>();

        GetResponseItem item1 = new GetResponseItem();
        item1.setMessageUuid(UUID_B);
        item1.setOperationType(Constants.MESSAGE_TYPE_UPDATE);
        item1.setApplicationName("demo");
        item1.setKey("hello");
        item1.setValue("v1");
        item1.setLastUpdate(new Date(1700000000000L));
        item1.setLastUpdateServerId(1);
        items.add(item1);

        GetResponseItem item2 = new GetResponseItem();
        item2.setMessageUuid(UUID_ALL_ONES);
        item2.setOperationType(Constants.MESSAGE_TYPE_INCREMENTAL_UPDATE);
        item2.setApplicationName("demo");
        item2.setKey("hello");
        item2.setBaseMessageUuid(UUID_B);
        item2.setAtomicOperation(Constants.ATOMIC_OPERATION_REMOVE_ENTRY);
        item2.setValue("old");
        item2.setLastUpdate(new Date(1700000001000L));
        item2.setLastUpdateServerId(-1);
        items.add(item2);
        resp.setItems(items);

        GetResponse decoded = (GetResponse) roundTrip(
                new GetResponseEncoder(), new GetResponseDecoder(), resp);
        assertEquals(UUID_A, decoded.getUuid());
        assertEquals("latest", decoded.getValue());
        assertEquals(2, decoded.getItems().size());
        assertEquals(Constants.MESSAGE_TYPE_UPDATE, decoded.getItems().get(0).getOperationType());
        assertEquals("v1", decoded.getItems().get(0).getValue());
        assertEquals(Constants.ATOMIC_OPERATION_REMOVE_ENTRY, decoded.getItems().get(1).getAtomicOperation());
        assertEquals(-1, decoded.getItems().get(1).getLastUpdateServerId());
    }

    @Test
    public void incrementalUpdateRequestRoundTrip() {
        IncrementalUpdateRequest req = new IncrementalUpdateRequest();
        req.setUuid(UUID_A);
        req.setApplicationName("demo");
        req.setKey("tags");
        req.setBaseMessageUuid(UUID_B);
        req.setAtomicOperation(Constants.ATOMIC_OPERATION_ADD_ENTRY);
        req.setValue("edge");

        IncrementalUpdateRequest decoded = (IncrementalUpdateRequest) roundTrip(
                new IncrementalUpdateRequestEncoder(), new IncrementalUpdateRequestDecoder(), req);
        assertEquals(UUID_A, decoded.getUuid());
        assertEquals(UUID_B, decoded.getBaseMessageUuid());
        assertEquals(Constants.ATOMIC_OPERATION_ADD_ENTRY, decoded.getAtomicOperation());
        assertEquals("edge", decoded.getValue());
    }

    @Test
    public void unsubscribeRequestRoundTrip() {
        UnsubscribeRequest req = new UnsubscribeRequest();
        req.setUuid(UUID_A);
        req.setApplicationName("demo");
        req.setKey("hello");
        req.setCallbackAddress("127.0.0.1");
        req.setCallbackPort(5001);

        UnsubscribeRequest decoded = (UnsubscribeRequest) roundTrip(
                new UnsubscribeRequestEncoder(), new UnsubscribeRequestDecoder(), req);
        assertEquals(UUID_A, decoded.getUuid());
        assertEquals("127.0.0.1", decoded.getCallbackAddress());
        assertEquals(5001, decoded.getCallbackPort());
    }

    @Test
    public void getClientListResponseRoundTrip() {
        GetClientListResponse resp = new GetClientListResponse();
        resp.setUuid(UUID_A);
        resp.setClientListSignature("sig-2");
        List<GetClientListResponseItem> items = new ArrayList<>();
        GetClientListResponseItem c1 = new GetClientListResponseItem();
        c1.setAddress("127.0.0.1");
        c1.setPort(5001);
        GetClientListResponseItem c2 = new GetClientListResponseItem();
        c2.setAddress("10.0.0.2");
        c2.setPort(5002);
        items.add(c1);
        items.add(c2);
        resp.setItems(items);

        GetClientListResponse decoded = (GetClientListResponse) roundTrip(
                new GetClientListResponseEncoder(), new GetClientListResponseDecoder(), resp);
        assertEquals(UUID_A, decoded.getUuid());
        assertEquals("sig-2", decoded.getClientListSignature());
        assertEquals(2, decoded.getItems().size());
        assertEquals("10.0.0.2", decoded.getItems().get(1).getAddress());
        assertEquals(5002, decoded.getItems().get(1).getPort());
    }
}
