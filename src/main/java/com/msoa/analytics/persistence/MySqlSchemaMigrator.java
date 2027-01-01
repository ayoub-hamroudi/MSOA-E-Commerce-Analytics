package com.msoa.analytics.persistence;

import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.time.Instant;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.init.ScriptUtils;

/** Versioned, fail-closed MySQL bootstrap. DDL is NOT claimed transactionally reversible. */
public final class MySqlSchemaMigrator {
    private static final String[] SCRIPTS={"V1__analytics_mysql.sql","V2__exact_event_time.sql","V3__import_provenance.sql"};
    private final JdbcTemplate jdbc;
    public MySqlSchemaMigrator(JdbcTemplate jdbc){this.jdbc=jdbc;}
    public void verify(){
        var tables=new java.util.HashSet<>(jdbc.queryForList("SELECT table_name FROM information_schema.tables WHERE table_schema=DATABASE() AND table_type='BASE TABLE'",String.class));
        if(!tables.equals(java.util.Set.of("received_records","business_events","price_history","analytics_schema_history","domain_events","receipt_domains","auth_observations","order_observations","shipping_observations","payment_observations","analytics_ingestion_guard","analytics_import_history")))throw new IllegalStateException("Unexpected or missing MySQL tables; no automatic repair");
        if(jdbc.queryForObject("SELECT count(*) FROM information_schema.referential_constraints WHERE constraint_schema=DATABASE()",Long.class)!=11)throw new IllegalStateException("MySQL foreign-key structure differs from the target schema");
        var versions=jdbc.queryForList("SELECT version,checksum FROM analytics_schema_history ORDER BY version");
        if(versions.size()!=SCRIPTS.length)throw new IllegalStateException("MySQL schema migration job required before runtime");
        for(int i=0;i<SCRIPTS.length;i++){
            try(var in=new ClassPathResource("db/mysql/"+SCRIPTS[i]).getInputStream()){
                String hash=EventFingerprints.sha256(new String(in.readAllBytes(),StandardCharsets.UTF_8).replace("\r\n","\n"));
                if(((Number)versions.get(i).get("version")).intValue()!=i+1 || !hash.equals(versions.get(i).get("checksum")))throw new IllegalStateException("MySQL migration checksum/version mismatch");
            }catch(java.io.IOException e){throw new IllegalStateException("Migration resource unavailable",e);}
        }
        if(jdbc.queryForObject("SELECT count(*) FROM domain_events WHERE occurred_epoch_second IS NULL OR occurred_nano IS NULL",Long.class)!=0)throw new IllegalStateException("Imported journal needs exact-time backfill before activation");
    }
    public void migrate(){
        jdbc.execute((ConnectionCallback<Void>)c->{
            String lock="analytics_schema:"+c.getCatalog();
            try(var p=c.prepareStatement("SELECT GET_LOCK(?,10)")){
                p.setString(1,lock);try(var rs=p.executeQuery()){rs.next();if(rs.getInt(1)!=1)throw new SQLException("Migration lock unavailable");}
            }
            try {
                boolean history=exists(c,"analytics_schema_history");
                if(!history){
                    try(var q=c.createStatement();var rs=q.executeQuery("SELECT count(*) FROM information_schema.tables WHERE table_schema=DATABASE()")){
                        rs.next();if(rs.getLong(1)!=0)throw new SQLException("Refusing nonempty unversioned MySQL database; inspect partial DDL or import explicitly");
                    }
                }
                int max=0;
                if(history)try(var q=c.createStatement();var rs=q.executeQuery("SELECT coalesce(max(version),0) FROM analytics_schema_history")){rs.next();max=rs.getInt(1);}
                if(max>SCRIPTS.length)throw new SQLException("Unsupported future MySQL schema");
                for(int i=0;i<SCRIPTS.length;i++){
                    var resource=new ClassPathResource("db/mysql/"+SCRIPTS[i]);
                    String sql;
                    try(var in=resource.getInputStream()){sql=new String(in.readAllBytes(),StandardCharsets.UTF_8).replace("\r\n","\n");}
                    catch(java.io.IOException e){throw new SQLException("Migration resource unavailable",e);}
                    String hash=EventFingerprints.sha256(sql);
                    if(i<max){
                        try(var q=c.prepareStatement("SELECT checksum FROM analytics_schema_history WHERE version=?")){
                            q.setInt(1,i+1);try(var rs=q.executeQuery()){if(!rs.next() || !hash.equals(rs.getString(1)))throw new SQLException("MySQL migration checksum/gap mismatch");}
                        }
                    } else {
                        ScriptUtils.executeSqlScript(c,resource);
                        try(var q=c.prepareStatement("INSERT INTO analytics_schema_history(version,checksum,applied_at) VALUES(?,?,?)")){
                            q.setInt(1,i+1);q.setString(2,hash);q.setString(3,Instant.now().toString());q.executeUpdate();
                        }
                    }
                }
            } finally {try(var p=c.prepareStatement("SELECT RELEASE_LOCK(?)")){p.setString(1,lock);p.execute();}}
            return null;
        });
    }
    private boolean exists(Connection c,String name)throws SQLException {
        try(var p=c.prepareStatement("SELECT count(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name=?")){
            p.setString(1,name);try(var rs=p.executeQuery()){rs.next();return rs.getInt(1)>0;}
        }
    }
}
