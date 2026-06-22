package net.ldoin.resilium.storage.provider;

import net.ldoin.resilium.storage.provider.jdbc.JdbcWorkflowStorageProvider;
import org.sqlite.SQLiteDataSource;

public class SqliteStorageProvider extends JdbcWorkflowStorageProvider {

    public SqliteStorageProvider(String jdbcUrl) {
        super(createDataSource(jdbcUrl));
    }

    private static SQLiteDataSource createDataSource(String jdbcUrl) {
        SQLiteDataSource dataSource = new SQLiteDataSource();
        dataSource.setUrl(jdbcUrl);
        return dataSource;
    }
}