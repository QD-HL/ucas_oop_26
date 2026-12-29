// Copyright (c) 2024 Institute of Software, Chinese Academy of Sciences
// Ripple is licensed under Mulan PSL v2.
// You can use this software according to the terms and conditions of the Mulan PSL v2.
// You may obtain a copy of Mulan PSL v2 at:
//          http://license.coscl.org.cn/MulanPSL2
// THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
// EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
// MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
// See the Mulan PSL v2 for more details.

package ripple.common.storage.sqlite;

import ripple.common.storage.RecycleStrategy;

import java.sql.PreparedStatement;
import java.sql.SQLException;

/**
 * @author Zhen Tang
 */
public class SqliteMaxNumberRecycleStrategy implements RecycleStrategy {
    private SqliteStorage storage;
    private int maxNumberOfMessages;

    public SqliteStorage getStorage() {
        return storage;
    }

    public void setStorage(SqliteStorage storage) {
        this.storage = storage;
    }

    public int getMaxNumberOfMessages() {
        return maxNumberOfMessages;
    }

    public void setMaxNumberOfMessages(int maxNumberOfMessages) {
        this.maxNumberOfMessages = maxNumberOfMessages;
    }

    public SqliteMaxNumberRecycleStrategy(SqliteStorage storage, int maxNumberOfMessages) {
        this.setStorage(storage);
        this.setMaxNumberOfMessages(maxNumberOfMessages);
    }

    // Use the same total order as LastWriteWinsResolver. History exposed to readers
    // stays bounded even if a disconnected peer holds thousands of pending messages.
    static final String RECENT = "WITH recent AS MATERIALIZED (" +
            "SELECT uuid, base_message_uuid FROM message WHERE item_application_name=?1 AND item_key=?2 " +
            "ORDER BY last_update DESC, last_update_id DESC, uuid DESC LIMIT ?3) ";
    static final String VISIBLE = RECENT + "SELECT * FROM message WHERE uuid IN (" +
            "SELECT uuid FROM recent UNION SELECT base_message_uuid FROM recent)";

    // Materialize the keep set before the cascading DELETE can change the ACK table.
    private static final String COLLECT = RECENT +
            ", retained AS MATERIALIZED (SELECT * FROM recent UNION " +
            "SELECT m.uuid, m.base_message_uuid FROM message m JOIN ack a ON a.message_uuid=m.uuid " +
            "WHERE m.item_application_name=?1 AND m.item_key=?2 AND EXISTS (" +
            "SELECT value FROM json_each(a.node_list) EXCEPT SELECT value FROM json_each(a.ack_nodes))) " +
            "DELETE FROM message WHERE item_application_name=?1 AND item_key=?2 " +
            "AND uuid NOT IN (SELECT uuid FROM retained UNION " +
            "SELECT base_message_uuid FROM retained WHERE base_message_uuid IS NOT NULL)";

    @Override
    public void recycle(String applicationName, String key) {
        synchronized (storage) {
            try (PreparedStatement p = storage.getConnection().prepareStatement(COLLECT)) {
                p.setString(1, applicationName);
                p.setString(2, key);
                p.setInt(3, maxNumberOfMessages);
                p.executeUpdate();
            } catch (SQLException e) {
                throw new IllegalStateException("Failed to collect message history", e);
            }
        }
    }
}
