// Copyright (c) 2023 Institute of Software, Chinese Academy of Sciences
// Ripple is licensed under Mulan PSL v2.
// You can use this software according to the terms and conditions of the Mulan PSL v2.
// You may obtain a copy of Mulan PSL v2 at:
//          http://license.coscl.org.cn/MulanPSL2
// THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
// EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
// MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
// See the Mulan PSL v2 for more details.

package ripple.server.core;

import io.netty.channel.Channel;
import ripple.common.tcp.message.Result;
import ripple.common.tcp.message.SyncRequest;
import ripple.common.tcp.message.SyncResponse;
import java.util.concurrent.TimeUnit;
import io.netty.util.concurrent.ScheduledFuture;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ripple.common.entity.AbstractMessage;
import ripple.common.entity.Ack;
import ripple.common.entity.IncrementalUpdateMessage;
import ripple.common.entity.UpdateMessage;
import ripple.common.entity.NodeMetadata;
import ripple.server.core.overlay.Overlay;
import ripple.server.helper.Api;

import java.util.AbstractMap.SimpleImmutableEntry;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * @author Zhen Tang
 */
public class Tracker {
    private static final Logger LOGGER = LoggerFactory.getLogger(Tracker.class);

    private Node node;
    private Overlay overlay;

    public Node getNode() {
        return node;
    }

    public void setNode(Node node) {
        this.node = node;
    }

    public Overlay getOverlay() {
        return overlay;
    }

    public void setOverlay(Overlay overlay) {
        this.overlay = overlay;
    }

    public Tracker(Node node, Overlay overlay) {
        this.setNode(node);
        this.setOverlay(overlay);
    }

    // Only server-to-server requests participate in replica confirmation.
    private final Map<UUID, PendingSync> pending = new ConcurrentHashMap<>();

    // A worker retry may overlap the first send. Allow one attempt per replica.
    private final Map<Map.Entry<UUID,Integer>, UUID> inFlight = new ConcurrentHashMap<>();

    private static final class PendingSync {
        final Channel channel;
        final UUID messageId;
        final int sourceId, targetId;
        final Map.Entry<UUID,Integer> key;
        volatile ScheduledFuture<?> expiry;

        PendingSync(Channel channel, SyncRequest request, int targetId) {
            this.channel = channel;
            this.messageId = request.getMessageUuid();
            this.sourceId = request.getLastUpdateServerId();
            this.targetId = targetId;
            this.key = new SimpleImmutableEntry<>(messageId, targetId);
        }
    }

    void sendSync(Channel channel, AbstractMessage message, int targetId) {
        sendSync(channel, message, targetId, null);
    }

    private void sendSync(Channel channel, AbstractMessage message, int targetId, UpdateMessage repairBase) {
        if (!channel.isActive()) return;
        SyncRequest request = Api.createSync(message);
        request.setRepairBase(repairBase);
        request.setFromId(node.getId());
        UUID id = request.getUuid();
        PendingSync entry = new PendingSync(channel, request, targetId);
        if (inFlight.putIfAbsent(entry.key, id) != null) return;
        pending.put(id, entry);
        try {
            // Time out this attempt only. The persistent ACK remains eligible for retry.
            entry.expiry = channel.eventLoop().schedule(() -> {
                forget(id, entry);
            }, 10, TimeUnit.SECONDS);
            channel.writeAndFlush(request).addListener(future -> {
                if (!future.isSuccess()) forget(id, entry);
            });
        } catch (RuntimeException e) {
            forget(id, entry);
            throw e;
        }
    }

    private boolean forget(UUID id, PendingSync entry) {
        if (!pending.remove(id, entry)) return false;
        inFlight.remove(entry.key, id);
        if (entry.expiry != null) entry.expiry.cancel(false);
        return true;
    }

    public void disconnected(Channel channel) {
        pending.forEach((id, entry) -> {
            if (entry.channel == channel) forget(id, entry);
        });
    }

    public void onSyncResponse(Channel channel, SyncResponse response) {
        UUID id = response.getUuid();
        PendingSync entry = pending.get(id);
        if (entry == null || entry.channel != channel || !forget(id, entry)) return;
        if (response.getResult() == Result.SUCCESS || response.getResult() == Result.DUPLICATED) {
            recordAck(entry.messageId, entry.sourceId, entry.targetId);
        }
    }

    public void retry() {
        List<Ack> acks = node.getStorage().getAckService().getAllAcks();
        if (acks == null) return;
        for (Ack ack : acks) {
            if (ack.getAckNodes().containsAll(ack.getNodeList())) continue;
            try {
                retrySending(ack.getMessageUuid());
            } catch (RuntimeException failure) {
                LOGGER.warn("Deferring retry of {}", ack.getMessageUuid(), failure);
            }
        }
    }

    public void retrySending(UUID messageUuid) {
        Set<Integer> missing = getNodesToRetry(messageUuid);
        if (missing.isEmpty()) return;
        AbstractMessage message = node.getStorage().getMessageService().getMessageByUuid(messageUuid);
        if (message == null) return; // Recycled after the ACK snapshot.
        UpdateMessage base = null;
        if (message instanceof IncrementalUpdateMessage) {
            UUID baseId = ((IncrementalUpdateMessage) message).getBaseMessageUuid();
            AbstractMessage original = node.getStorage().getMessageService().getMessageByUuid(baseId);
            if (!(original instanceof UpdateMessage)) {
                LOGGER.warn("Missing base {} for {}", baseId, messageUuid);
                return;
            }
            base = (UpdateMessage) original;
        }
        for (Integer id : missing) {
            NodeMetadata metadata = node.findServerById(id);
            if (metadata == null || id == node.getId()) continue;
            Channel channel = node.getApiServer().findChannel(metadata.getAddress(), metadata.getPort());
            if (channel == null || !channel.isWritable()) continue;
            try {
                sendSync(channel, message, id, base);
            } catch (RuntimeException failure) {
                LOGGER.warn("Deferring retry of {} to node {}", messageUuid, id, failure);
            }
        }
    }

    List<Integer> targetsFor(AbstractMessage message) {
        List<Integer> targets = new ArrayList<>();
        targets.add(node.getId());
        for (NodeMetadata peer : overlay.calculateNodesToCollectAck(message)) {
            if (peer.getId() != node.getId()) targets.add(peer.getId());
        }
        return targets;
    }

    public void recordAck(UUID messageUuid, int sourceId, int nodeId) {
        if (sourceId == node.getId()) {
            // A late ACK for a recycled version terminates here, never forward to self.
            Ack ack = node.getStorage().getAckService().getAck(messageUuid);
            if (ack != null && ack.getNodeList().contains(nodeId) && !ack.getAckNodes().contains(nodeId)) {
                node.getStorage().getAckService().recordAck(messageUuid, nodeId);
            }
            return;
        }
        NodeMetadata source = node.findServerById(sourceId);
        if (source == null) return;
        Channel channel = node.getApiServer().findChannel(source.getAddress(), source.getPort());
        if (channel != null) Api.ack(channel, messageUuid, sourceId, nodeId);
    }

    public Set<Integer> getNodesToRetry(UUID messageUuid) {
        Ack ack = node.getStorage().getAckService().getAck(messageUuid);
        Set<Integer> missing = new HashSet<>();
        if (ack != null) {
            missing.addAll(ack.getNodeList());
            missing.removeAll(ack.getAckNodes());
        }
        return missing;
    }
}
