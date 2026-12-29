// Copyright (c) 2023 Institute of Software, Chinese Academy of Sciences
// Ripple is licensed under Mulan PSL v2.
// You can use this software according to the terms and conditions of the Mulan PSL v2.
// You may obtain a copy of Mulan PSL v2 at:
//          http://license.coscl.org.cn/MulanPSL2
// THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
// EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
// MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
// See the Mulan PSL v2 for more details.

package ripple.common.storage.sqlite;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;
import ripple.common.entity.Ack;
import ripple.common.storage.AckService;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;

/**
 * @author Zhen Tang
 */
public class SqliteAckService implements AckService {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private final SqliteStorage storage;

    public SqliteAckService(SqliteStorage storage) { this.storage = storage; }

    private PreparedStatement prepare(String sql) throws SQLException {
        return storage.getConnection().prepareStatement(sql);
    }

    @Override
    public boolean initAck(UUID id, List<Integer> targets) {
        synchronized (storage) {
            try (PreparedStatement p = prepare("INSERT INTO ack(message_uuid,node_list,ack_nodes) VALUES(?,?,'[]')")) {
                p.setString(1, id.toString());
                p.setString(2, MAPPER.writeValueAsString(new HashSet<>(targets)));
                return p.executeUpdate() == 1;
            } catch (SQLException | JsonProcessingException e) {
                throw new IllegalStateException("Cannot initialize ACK", e);
            }
        }
    }

    private Ack parseAck(ResultSet rs) throws SQLException, JsonProcessingException {
        JavaType type = MAPPER.getTypeFactory().constructCollectionType(HashSet.class, Integer.class);
        Ack ack = new Ack();
        ack.setMessageUuid(UUID.fromString(rs.getString("message_uuid")));
        ack.setNodeList(MAPPER.readValue(rs.getString("node_list"), type));
        ack.setAckNodes(MAPPER.readValue(rs.getString("ack_nodes"), type));
        return ack;
    }

    @Override
    public Ack getAck(UUID id) {
        synchronized (storage) {
            try (PreparedStatement p = prepare("SELECT * FROM ack WHERE message_uuid=?")) {
                p.setString(1, id.toString());
                try (ResultSet rs = p.executeQuery()) { return rs.next() ? parseAck(rs) : null; }
            } catch (SQLException | JsonProcessingException e) {
                throw new IllegalStateException("Cannot read ACK", e);
            }
        }
    }

    @Override
    public List<Ack> getAllAcks() {
        synchronized (storage) {
            try (PreparedStatement p = prepare("SELECT * FROM ack ORDER BY rowid");
                 ResultSet rs = p.executeQuery()) {
                List<Ack> result = new ArrayList<>();
                while (rs.next()) result.add(parseAck(rs));
                return result;
            } catch (SQLException | JsonProcessingException e) {
                throw new IllegalStateException("Cannot scan ACKs", e);
            }
        }
    }

    @Override
    public boolean recordAck(UUID id, int serverId) {
        synchronized (storage) {
            Ack ack = getAck(id);
            if (ack == null || !ack.getNodeList().contains(serverId)) return false;
            if (!ack.getAckNodes().add(serverId)) return true;
            try (PreparedStatement p = prepare("UPDATE ack SET ack_nodes=? WHERE message_uuid=?")) {
                p.setString(1, MAPPER.writeValueAsString(ack.getAckNodes()));
                p.setString(2, id.toString());
                return p.executeUpdate() == 1;
            } catch (SQLException | JsonProcessingException e) {
                throw new IllegalStateException("Cannot record ACK", e);
            }
        }
    }

    @Override
    public boolean removeAck(UUID id) {
        synchronized (storage) {
            try (PreparedStatement p = prepare("DELETE FROM ack WHERE message_uuid=?")) {
                Ack ack = getAck(id);
                if (ack == null || !ack.getAckNodes().containsAll(ack.getNodeList())) return false;
                p.setString(1, id.toString());
                return p.executeUpdate() == 1;
            } catch (SQLException e) {
                throw new IllegalStateException("Cannot remove ACK", e);
            }
        }
    }
}
