package dev.portfolio.wms;
import java.sql.*;import java.security.SecureRandom;import java.nio.file.*;import java.util.*;import java.time.*;import com.fasterxml.jackson.databind.ObjectMapper;import org.flywaydb.core.Flyway;
final class Bootstrap{
 static String secret(){byte[] b=new byte[32];new SecureRandom().nextBytes(b);return Base64.getUrlEncoder().withoutPadding().encodeToString(b);}
 static void run()throws Exception{
  String url=Guard.env("WMS_DB_URL"),password=Guard.env("WMS_DB_PASSWORD"),rootPassword=Guard.env("WMS_ROOT_PASSWORD");Path descriptor=Path.of(Guard.env("WMS_DESCRIPTOR"));if(Files.exists(descriptor)||!password.matches("[A-Za-z0-9_-]{43}")||!rootPassword.matches("[A-Za-z0-9_-]{43}"))throw new IllegalStateException("fresh_fixture_required");
  try(Connection c=DriverManager.getConnection(url.replace("/wms_sandbox?","/?"),"root","");Statement st=c.createStatement()){
   try(ResultSet r=st.executeQuery("SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='wms_sandbox'")){r.next();if(r.getInt(1)!=0)throw new IllegalStateException("existing_schema_rejected");}st.execute("CREATE DATABASE wms_sandbox CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_as_cs");
  }
  Flyway.configure().dataSource(url,"root","").locations("classpath:db/migration").target("003").load().migrate();
  String orgA=UUID.randomUUID().toString(),orgB=UUID.randomUUID().toString();Map<String,String> users=new LinkedHashMap<>(),sessions=new LinkedHashMap<>();
  try(Connection c=DriverManager.getConnection(url,"root","");Statement st=c.createStatement()){
   try(PreparedStatement p=c.prepareStatement("INSERT INTO organization VALUES(?,?),(?,?)")){p.setString(1,orgA);p.setString(2,"한빛 물류");p.setString(3,orgB);p.setString(4,"서해 유통");p.executeUpdate();}
   for(String k:List.of("managerA","operatorA","viewerA","managerB")){
    String id=UUID.randomUUID().toString();users.put(k,id);try(PreparedStatement p=c.prepareStatement("INSERT INTO app_user VALUES(?,?)")){p.setString(1,id);p.setString(2,switch(k){case"managerA"->"김민서";case"operatorA"->"이도윤";case"viewerA"->"박서연";default->"정지훈";});p.executeUpdate();}
    try(PreparedStatement p=c.prepareStatement("INSERT INTO membership VALUES(?,?,?)")){p.setString(1,k.equals("managerB")?orgB:orgA);p.setString(2,id);p.setString(3,k.startsWith("manager")?"MANAGER":k.startsWith("operator")?"OPERATOR":"VIEWER");p.executeUpdate();}
   }
   for(String k:List.of("managerA","operatorA","viewerA","managerB","expired","revoked")){String token=secret();sessions.put(k,token);try(PreparedStatement p=c.prepareStatement("INSERT INTO app_session VALUES(?,?,?,?,?)")){p.setString(1,WmsService.sha(token));p.setString(2,k.equals("managerB")?orgB:orgA);p.setString(3,users.getOrDefault(k,users.get("managerA")));p.setTimestamp(4,Timestamp.from(Instant.now().plusSeconds(k.equals("expired")?-60:3600)));p.setTimestamp(5,k.equals("revoked")?Timestamp.from(Instant.now()):null);p.executeUpdate();}}
   st.execute("CREATE USER 'wms_runtime'@'localhost' IDENTIFIED BY '"+password+"'");
   for(String t:List.of("organization","app_user","membership","app_session","resource_identity","warehouse","location","item","warehouse_document","document_line","inventory_balance","resource_event","stock_journal","deletion_receipt","idempotency_record","flyway_schema_history"))st.execute("GRANT SELECT ON wms_sandbox."+t+" TO 'wms_runtime'@'localhost'");
   st.execute("GRANT UPDATE(token_hash) ON wms_sandbox.app_session TO 'wms_runtime'@'localhost'");st.execute("GRANT UPDATE(role) ON wms_sandbox.membership TO 'wms_runtime'@'localhost'");
   for(String t:List.of("warehouse","location","item","warehouse_document","inventory_balance"))st.execute("GRANT INSERT,UPDATE,DELETE ON wms_sandbox."+t+" TO 'wms_runtime'@'localhost'");
   for(String t:List.of("document_line","resource_event"))st.execute("GRANT INSERT,DELETE ON wms_sandbox."+t+" TO 'wms_runtime'@'localhost'");
   for(String t:List.of("resource_identity","stock_journal","deletion_receipt","idempotency_record"))st.execute("GRANT INSERT ON wms_sandbox."+t+" TO 'wms_runtime'@'localhost'");
   st.execute("GRANT UPDATE(deleted_at) ON wms_sandbox.resource_identity TO 'wms_runtime'@'localhost'");
   st.execute("GRANT UPDATE(response_json,response_status,etag) ON wms_sandbox.idempotency_record TO 'wms_runtime'@'localhost'");
   st.execute("ALTER USER 'root'@'localhost' IDENTIFIED BY '"+rootPassword+"'");
  }
  Map<String,Object> f=new LinkedHashMap<>();f.put("syntheticOnly",true);f.put("apiUrl","http://127.0.0.1:3420");f.put("organizationA",orgA);f.put("organizationB",orgB);f.put("users",users);f.put("sessions",sessions);f.put("sessionExpiresAt",Instant.now().plusSeconds(3600).toString());f.put("dbUrl",url);f.put("dbRootPassword",rootPassword);f.put("dbRuntimePassword",password);new ObjectMapper().writeValue(descriptor.toFile(),f);
 }
}
