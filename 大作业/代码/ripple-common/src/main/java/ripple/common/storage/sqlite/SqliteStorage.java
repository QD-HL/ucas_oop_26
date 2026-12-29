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

import ripple.common.storage.AckService;
import ripple.common.storage.ItemService;
import ripple.common.storage.MessageService;
import ripple.common.storage.RecycleStrategy;
import ripple.common.storage.ReplicaStorage;
import ripple.common.entity.AbstractMessage;
import ripple.common.entity.Constants;
import ripple.common.entity.IncrementalUpdateMessage;
import ripple.common.entity.UpdateMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.List;
import java.util.UUID;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * @author Zhen Tang
 */
public class SqliteStorage implements ReplicaStorage {
    private static final Logger LOG = LoggerFactory.getLogger(SqliteStorage.class);
    private long highWater;
    private String location;

    @Override
    public synchronized long nextTimestamp() {
        highWater = Math.max(System.currentTimeMillis(), Math.addExact(highWater, 1));
        return highWater;
    }
    private Connection connection;
    private ItemService itemService;
    private MessageService messageService;
    private AckService ackService;
    private RecycleStrategy recycleStrategy;

    @Override
    public String getLocation() {
        return location;
    }

    private void setLocation(String location) {
        this.location = location;
    }

    public Connection getConnection() {
        return connection;
    }

    private void setConnection(Connection connection) {
        this.connection = connection;
    }

    @Override
    public ItemService getItemService() {
        return itemService;
    }

    private void setItemService(ItemService itemService) {
        this.itemService = itemService;
    }

    @Override
    public MessageService getMessageService() {
        return messageService;
    }

    private void setMessageService(MessageService messageService) {
        this.messageService = messageService;
    }

    @Override
    public AckService getAckService() {
        return ackService;
    }

    private void setAckService(AckService ackService) {
        this.ackService = ackService;
    }

    @Override
    public RecycleStrategy getRecycleStrategy() {
        return recycleStrategy;
    }

    public void setRecycleStrategy(RecycleStrategy recycleStrategy) {
        this.recycleStrategy = recycleStrategy;
    }

    public SqliteStorage(String location, int maxNumberOfMessagePerItem) {
        this.setLocation(location);
        this.setItemService(new SqliteItemService(this));
        this.setMessageService(new SqliteMessageService(this));
        this.setAckService(new SqliteAckService(this));
        this.setRecycleStrategy(new SqliteMaxNumberRecycleStrategy(this, maxNumberOfMessagePerItem));
        this.init();
    }

    private void init() {
        try {
            this.setConnection(DriverManager.getConnection("jdbc:sqlite:" + this.getLocation()));
            this.initTables();
        } catch (SQLException exception) {
            close();
            throw new IllegalStateException("Unable to initialize SQLite", exception);
        }
    }

    private void initTables() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute("PRAGMA synchronous = FULL;");
            statement.execute("PRAGMA foreign_keys = ON;");

            // Item: application_name, item_key
            statement.execute("CREATE TABLE IF NOT EXISTS [item] " +
                    "([application_name] TEXT NOT NULL," +
                    " [key] TEXT NOT NULL, " +
                    "PRIMARY KEY ([application_name], [key]));");

            // Message: uuid, item_application_name, item_key, message_type, base_message_uuid, atomic_operation, new_value, last_update, last_update_id
            statement.execute("CREATE TABLE IF NOT EXISTS [message] " +
                    "([uuid] TEXT NOT NULL, " +
                    "[item_application_name] TEXT NOT NULL, " +
                    "[item_key] TEXT NOT NULL, " +
                    "[message_type] TEXT NOT NULL, " +
                    "[base_message_uuid] TEXT, " +
                    "[atomic_operation] TEXT, " +
                    "[new_value] TEXT, " +
                    "[last_update] INTEGER NOT NULL, " +
                    "[last_update_id] INTEGER NOT NULL, " +
                    "PRIMARY KEY ([uuid]), " +
                    "FOREIGN KEY ([item_application_name], [item_key]) REFERENCES [item]([application_name], [key]) ON DELETE CASCADE ON UPDATE CASCADE);");

            // Ack: message_uuid, node_list, ack_nodes
            statement.execute("CREATE TABLE IF NOT EXISTS [ack] " +
                    "([message_uuid] TEXT NOT NULL, " +
                    "[node_list] TEXT NOT NULL, " +
                    "[ack_nodes] TEXT, " +
                    "PRIMARY KEY ([message_uuid]), " +
                    "FOREIGN KEY ([message_uuid]) REFERENCES [message]([uuid]) ON DELETE CASCADE ON UPDATE CASCADE);");


            statement.execute("CREATE INDEX IF NOT EXISTS msg_order ON message(" +
                    "item_application_name, item_key, last_update DESC, last_update_id DESC, uuid DESC)");
            try (ResultSet rs = statement.executeQuery("SELECT COALESCE(MAX(last_update),0) FROM message")) {
                if (rs.next()) highWater = rs.getLong(1);
            }
            // A receipt survives payload collection. It is not a second copy of the value.
            statement.execute("CREATE TABLE IF NOT EXISTS retired(uuid TEXT PRIMARY KEY NOT NULL) WITHOUT ROWID");
            statement.execute("CREATE TRIGGER IF NOT EXISTS remember_retired AFTER DELETE ON message " +
                    "BEGIN INSERT OR IGNORE INTO retired(uuid) VALUES (OLD.uuid); END");
        }
    }

    private boolean committed(UUID id) throws SQLException {
        try (PreparedStatement q = connection.prepareStatement(
                "SELECT 1 FROM message WHERE uuid=? UNION ALL SELECT 1 FROM retired WHERE uuid=? LIMIT 1")) {
            q.setString(1, id.toString());
            q.setString(2, id.toString());
            try (ResultSet rs = q.executeQuery()) { return rs.next(); }
        }
    }

    private void ensureBase(IncrementalUpdateMessage delta, UpdateMessage repair) throws SQLException {
        if (!Constants.ATOMIC_OPERATION_ADD_ENTRY.equals(delta.getAtomicOperation())
                && !Constants.ATOMIC_OPERATION_REMOVE_ENTRY.equals(delta.getAtomicOperation())) {
            throw new SQLException("Unsupported delta operation");
        }
        AbstractMessage base = messageService.getMessageByUuid(delta.getBaseMessageUuid());
        boolean missing = base == null;
        if (missing) base = repair;
        if (!(base instanceof UpdateMessage) || !base.getUuid().equals(delta.getBaseMessageUuid())
                || !base.getKey().equals(delta.getKey())
                || !base.getApplicationName().equals(delta.getApplicationName())) {
            throw new SQLException("No matching full base for delta");
        }
        // A restored dependency is not a new publication. Do not re-dispatch its callbacks.
        if (missing && !messageService.newMessage(base)) throw new SQLException("Base insert failed");
    }

    // All services using this single JDBC connection take the same reentrant monitor.
    // No callback, network write or response is allowed inside the transaction.
    @Override
    public synchronized Write accept(AbstractMessage message, List<Integer> targets, UpdateMessage repairBase) {
        try {
            if (committed(message.getUuid())) return Write.ALREADY_COMMITTED;
            connection.setAutoCommit(false);
            try {
                itemService.newItem(message.getApplicationName(), message.getKey());
                if (message instanceof IncrementalUpdateMessage) {
                    ensureBase((IncrementalUpdateMessage) message, targets == null ? repairBase : null);
                }
                if (!messageService.newMessage(message)) throw new SQLException("Message insert failed");
                if (targets != null && (!ackService.initAck(message.getUuid(), targets)
                        || !ackService.recordAck(message.getUuid(), message.getLastUpdateServerId()))) {
                    throw new SQLException("ACK initialization failed");
                }
                recycleStrategy.recycle(message.getApplicationName(), message.getKey());
                connection.commit();
                highWater = Math.max(highWater, message.getLastUpdate().getTime());
                return Write.INSERTED;
            } catch (Exception failure) {
                try {
                    connection.rollback();
                } catch (SQLException rollbackFailure) {
                    failure.addSuppressed(rollbackFailure);
                    close(); // Never turn auto-commit back on after a failed rollback.
                }
                throw failure;
            } finally {
                if (!connection.isClosed()) connection.setAutoCommit(true);
            }
        } catch (Exception failure) {
            LOG.warn("Rejected message {}: {}", message.getUuid(), failure.toString());
            return Write.REJECTED;
        }
    }

    @Override
    public synchronized void close() {
        try {
            if (this.getConnection() != null) {
                this.getConnection().close();
            }
        } catch (SQLException exception) {
            exception.printStackTrace();
        }
    }
}
