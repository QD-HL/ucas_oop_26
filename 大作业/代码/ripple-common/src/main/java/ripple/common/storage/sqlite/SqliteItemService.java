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

import ripple.common.entity.Item;
import ripple.common.storage.ItemService;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

/**
 * @author Zhen Tang
 */
public class SqliteItemService implements ItemService {
    private SqliteStorage storage;

    public SqliteStorage getStorage() {
        return storage;
    }

    public void setStorage(SqliteStorage storage) {
        this.storage = storage;
    }

    public SqliteItemService(SqliteStorage storage) {
        this.setStorage(storage);
    }

    @Override
    public Item getItem(String applicationName, String key) {
        synchronized (storage) {
            try (PreparedStatement p = storage.getConnection().prepareStatement(
                    "SELECT 1 FROM item WHERE application_name=? AND [key]=?")) {
                p.setString(1, applicationName);
                p.setString(2, key);
                try (ResultSet rs = p.executeQuery()) {
                    return rs.next() ? new Item(applicationName, key) : null;
                }
            } catch (SQLException e) {
                throw new IllegalStateException("Cannot read item", e);
            }
        }
    }

    @Override
    public List<Item> getAllItems() {
        synchronized (storage) {
            try (Statement p = storage.getConnection().createStatement();
                 ResultSet rs = p.executeQuery("SELECT application_name, [key] FROM item")) {
                List<Item> result = new ArrayList<>();
                while (rs.next()) result.add(new Item(rs.getString(1), rs.getString(2)));
                return result;
            } catch (SQLException e) {
                throw new IllegalStateException("Cannot list items", e);
            }
        }
    }

    @Override
    public boolean newItem(String applicationName, String key) {
        synchronized (storage) {
            try (PreparedStatement p = storage.getConnection().prepareStatement(
                    "INSERT INTO item(application_name, [key]) VALUES(?,?) ON CONFLICT DO NOTHING")) {
                p.setString(1, applicationName);
                p.setString(2, key);
                return p.executeUpdate() == 1;
            } catch (SQLException e) {
                throw new IllegalStateException("Cannot insert item", e);
            }
        }
    }
}
