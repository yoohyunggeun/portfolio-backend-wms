package dev.portfolio.wms;
import java.time.*;import java.sql.Timestamp;import java.util.*;
/** Fixed organization adapter. Entire visitor cleanup differs from business purge. */
final class DemoModel{
 static boolean task(){return false;}
 static String dbUrl(){return Guard.env("WMS_DB_URL");}
 static Map<String,String> roles(){return Map.of("managerA","MANAGER","operatorA","OPERATOR","viewerA","VIEWER");}
 static String display(String key){return key.equals("managerA")?"창고 관리자":key.equals("operatorA")?"창고 담당":"조회 담당";}
 static void seed(DemoService d,String space,String scope,Instant end){
  d.db.update("INSERT INTO organization(id,name) VALUES(?,?)",scope,"나의 창고 체험");
  for(var r:new TreeMap<>(roles()).entrySet()){String id=UUID.randomUUID().toString();d.db.update("INSERT INTO app_user(id,display_name) VALUES(?,?)",id,display(r.getKey()));d.db.update("INSERT INTO membership VALUES(?,?,?)",scope,id,r.getValue());d.db.update("INSERT INTO demo_actor(space_id,actor_key,user_id,role,display_name) VALUES(?,?,?,?,?)",space,r.getKey(),id,r.getValue(),display(r.getKey()));d.db.update("INSERT INTO app_session(token_hash,organization_id,user_id,expires_at,revoked_at) VALUES(?,?,?,?,NULL)",DemoService.sha(d.token(space,r.getKey())),scope,id,Timestamp.from(end));}
  String actor=d.db.queryForObject("SELECT user_id FROM demo_actor WHERE space_id=? AND actor_key='managerA'",String.class,space);String wh=UUID.randomUUID().toString();identity(d,wh,scope,actor,"WAREHOUSE");d.db.update("INSERT INTO warehouse(id,organization_id,code,name,created_at,updated_at) VALUES(?,?,?, ?,UTC_TIMESTAMP(6),UTC_TIMESTAMP(6))",wh,scope,"MAIN","물류 창고");
  for(String type:List.of("RECEIVING","STORAGE","DISPATCH")){String loc=UUID.randomUUID().toString();identity(d,loc,scope,actor,"LOCATION");d.db.update("INSERT INTO location(id,organization_id,warehouse_id,code,name,location_type,created_at,updated_at) VALUES(?,?,?,?,?,?,UTC_TIMESTAMP(6),UTC_TIMESTAMP(6))",loc,scope,wh,type,type.equals("RECEIVING")?"입고 대기":type.equals("STORAGE")?"일반 보관":"출고 대기",type);}
  String item=UUID.randomUUID().toString();identity(d,item,scope,actor,"ITEM");d.db.update("INSERT INTO item(id,organization_id,sku,name,created_at,updated_at) VALUES(?,?,?,?,UTC_TIMESTAMP(6),UTC_TIMESTAMP(6))",item,scope,"BOX-STANDARD","표준 포장 상자");
 }
 static void identity(DemoService d,String id,String scope,String actor,String type){d.db.update("INSERT INTO resource_identity(id,organization_id,type,actor_id,created_at) VALUES(?,?,?,?,UTC_TIMESTAMP(6))",id,scope,type,actor);}
 static void clean(DemoService d,String space,String scope){
  if(d.db.queryForObject("SELECT COUNT(*) FROM demo_space WHERE id=? AND scope_id=? AND state='DRAINING'",Long.class,space,scope)!=1)throw new IllegalStateException("demo_cleanup_scope");
  var actors=d.db.queryForList("SELECT user_id FROM demo_actor WHERE space_id=?",space);
  for(var a:actors)if(d.db.queryForObject("SELECT COUNT(*) FROM membership WHERE user_id=? AND organization_id<>?",Long.class,a.get("user_id"),scope)!=0)throw new IllegalStateException("demo_cross_scope_actor");
  for(String table:List.of("idempotency_record","deletion_receipt","stock_journal","resource_event","document_line","warehouse_document","inventory_balance","location","item","warehouse","resource_identity"))d.db.update("DELETE FROM "+table+" WHERE organization_id=?",scope);
  d.db.update("DELETE FROM demo_request WHERE space_id=?",space);d.db.update("DELETE FROM demo_lease WHERE space_id=?",space);
  d.db.update("DELETE FROM app_session WHERE organization_id=?",scope);d.db.update("DELETE FROM membership WHERE organization_id=?",scope);d.db.update("DELETE FROM organization WHERE id=?",scope);d.db.update("DELETE FROM demo_actor WHERE space_id=?",space);
  for(var a:actors)d.db.update("DELETE FROM app_user WHERE id=?",a.get("user_id"));
 }
}
