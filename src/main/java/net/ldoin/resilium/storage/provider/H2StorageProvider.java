package net.ldoin.resilium.storage.provider;

import net.ldoin.resilium.storage.provider.jdbc.JdbcWorkflowStorageProvider;
import org.h2.jdbcx.JdbcDataSource;

public class H2StorageProvider extends JdbcWorkflowStorageProvider {

    public H2StorageProvider(String jdbcUrl) {
        super(createDataSource(jdbcUrl));
    }

    private static JdbcDataSource createDataSource(String jdbcUrl) {
        JdbcDataSource dataSource = new JdbcDataSource();
        dataSource.setURL(jdbcUrl);
        return dataSource;
    }
}