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

import ripple.common.entity.AbstractMessage;
import ripple.common.entity.Constants;
import ripple.common.entity.DeleteMessage;
import ripple.common.entity.IncrementalUpdateMessage;
import ripple.common.entity.UpdateMessage;
import ripple.common.storage.MessageService;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.UUID;

/**
 * @author Zhen Tang
 */
public class SqliteMessageService implements MessageService {
    private SqliteStorage storage;

    public SqliteStorage getStorage() {
        return storage;
    }

    public void setStorage(SqliteStorage storage) {
        this.storage = storage;
    }

    public SqliteMessageService(SqliteStorage storage) {
        this.setStorage(storage);
    }

    @Override
    public boolean newMessage(AbstractMessage message) {
        synchronized (storage) {
            String sql = "INSERT INTO message(uuid,item_application_name,item_key,message_type," +
                    "last_update,last_update_id,new_value,base_message_uuid,atomic_operation) VALUES(?,?,?,?,?,?,?,?,?)";
            try (PreparedStatement p = storage.getConnection().prepareStatement(sql)) {
                p.setString(1, message.getUuid().toString());
                p.setString(2, message.getApplicationName());
                p.setString(3, message.getKey());
                p.setString(4, message.getType());
                p.setLong(5, message.getLastUpdate().getTime());
                p.setInt(6, message.getLastUpdateServerId());
                String value = null, base = null, operation = null;
                if (message instanceof UpdateMessage) {
                    value = ((UpdateMessage) message).getValue();
                } else if (message instanceof IncrementalUpdateMessage) {
                    IncrementalUpdateMessage delta = (IncrementalUpdateMessage) message;
                    value = delta.getValue();
                    base = delta.getBaseMessageUuid().toString();
                    operation = delta.getAtomicOperation();
                } else if (!(message instanceof DeleteMessage)) return false;
                p.setString(7, value);
                p.setString(8, base);
                p.setString(9, operation);
                return p.executeUpdate() == 1;
            } catch (SQLException e) {
                org.slf4j.LoggerFactory.getLogger(getClass()).warn("Insert failed: {}", e.toString());
                return false;
            }
        }
    }

    @Override
    public boolean exist(UUID messageUuid) {
        synchronized (storage) {
            try (PreparedStatement p = storage.getConnection().prepareStatement("SELECT 1 FROM message WHERE uuid=?")) {
                p.setString(1, messageUuid.toString());
                try (ResultSet rs = p.executeQuery()) { return rs.next(); }
            } catch (SQLException e) {
                throw new IllegalStateException("Message lookup failed", e);
            }
        }
    }

    @Override
    public AbstractMessage getMessageByUuid(UUID messageUuid) {
        synchronized (storage) {
            try (PreparedStatement p = storage.getConnection().prepareStatement("SELECT * FROM message WHERE uuid=?")) {
                p.setString(1, messageUuid.toString());
                try (ResultSet rs = p.executeQuery()) { return rs.next() ? parseMessage(rs) : null; }
            } catch (SQLException e) {
                throw new IllegalStateException("Message lookup failed", e);
            }
        }
    }

    @Override
    public List<AbstractMessage> findMessages(String applicationName, String key) {
        synchronized (storage) {
            storage.getRecycleStrategy().recycle(applicationName, key);
            boolean bounded = storage.getRecycleStrategy() instanceof SqliteMaxNumberRecycleStrategy;
            String sql = bounded ? SqliteMaxNumberRecycleStrategy.VISIBLE :
                    "SELECT * FROM message WHERE item_application_name=? AND item_key=?";
            try (PreparedStatement p = storage.getConnection().prepareStatement(sql)) {
                p.setString(1, applicationName);
                p.setString(2, key);
                if (bounded) p.setInt(3, ((SqliteMaxNumberRecycleStrategy) storage.getRecycleStrategy()).getMaxNumberOfMessages());
                List<AbstractMessage> result = new ArrayList<>();
                try (ResultSet rs = p.executeQuery()) {
                    while (rs.next()) result.add(parseMessage(rs));
                }
                return result;
            } catch (SQLException e) {
                throw new IllegalStateException("History lookup failed", e);
            }
        }
    }

    private AbstractMessage parseMessage(ResultSet resultSet) throws SQLException {
        AbstractMessage message = null;
        UUID uuid = UUID.fromString(resultSet.getString("uuid"));
        String type = resultSet.getString("message_type");
        String itemApplicationName = resultSet.getString("item_application_name");
        String itemKey = resultSet.getString("item_key");
        Date lastUpdate = new Date(resultSet.getLong("last_update"));
        int lastUpdateServerId = resultSet.getInt("last_update_id");
        if (type.equals(Constants.MESSAGE_TYPE_UPDATE)) {
            String value = resultSet.getString("new_value");
            message = new UpdateMessage();
            message.setUuid(uuid);
            message.setType(type);
            message.setApplicationName(itemApplicationName);
            message.setKey(itemKey);
            ((UpdateMessage) message).setValue(value);
            message.setLastUpdate(lastUpdate);
            message.setLastUpdateServerId(lastUpdateServerId);
        } else if (type.equals(Constants.MESSAGE_TYPE_DELETE)) {
            message = new DeleteMessage();
            message.setUuid(uuid);
            message.setType(type);
            message.setApplicationName(itemApplicationName);
            message.setKey(itemKey);
            message.setLastUpdate(lastUpdate);
            message.setLastUpdateServerId(lastUpdateServerId);
        } else if (type.equals(Constants.MESSAGE_TYPE_INCREMENTAL_UPDATE)) {
            UUID baseMessageUuid = UUID.fromString(resultSet.getString("base_message_uuid"));
            String atomicOperation = resultSet.getString("atomic_operation");
            String value = resultSet.getString("new_value");
            message = new IncrementalUpdateMessage();
            message.setUuid(uuid);
            message.setType(type);
            message.setApplicationName(itemApplicationName);
            message.setKey(itemKey);
            ((IncrementalUpdateMessage) message).setBaseMessageUuid(baseMessageUuid);
            ((IncrementalUpdateMessage) message).setAtomicOperation(atomicOperation);
            ((IncrementalUpdateMessage) message).setValue(value);
            message.setLastUpdate(lastUpdate);
            message.setLastUpdateServerId(lastUpdateServerId);
        }
        return message;
    }
}
