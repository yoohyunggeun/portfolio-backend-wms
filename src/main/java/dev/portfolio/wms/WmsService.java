package dev.portfolio.wms;
import org.springframework.stereotype.Service;import org.springframework.jdbc.core.JdbcTemplate;import org.springframework.transaction.*;import org.springframework.transaction.support.TransactionTemplate;import org.springframework.dao.*;import com.fasterxml.jackson.databind.*;import java.util.*;import java.nio.charset.StandardCharsets;import java.security.*;import java.sql.Timestamp;import java.time.*;import java.util.function.*;
@Service class WmsService{
 final JdbcTemplate db;final TransactionTemplate tx;final ObjectMapper json;
 WmsService(JdbcTemplate d,PlatformTransactionManager m,ObjectMapper j){db=d;tx=new TransactionTemplate(m);tx.setTimeout(8);tx.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);json=j;}
 record Actor(String userId,String organizationId,String role,String hash,String expiresAt){}
 record Reply(int status,Map<String,Object> body,String etag,boolean replay){}
 static String sha(String s){try{return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8)));}catch(Exception e){throw new IllegalStateException();}}
 static void uuid(String s){if(s==null||!s.matches("[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"))throw Problem.bad();}
 static String iso(Object o){if(o==null)return null;if(o instanceof Timestamp t)return t.toInstant().toString();if(o instanceof LocalDateTime t)return t.toInstant(ZoneOffset.UTC).toString();throw new IllegalStateException("time_type");}
 static long n(Map<String,Object> m,String k){return ((Number)m.get(k)).longValue();}
 static void role(Actor a,String required){if(required!=null&&(required.equals("WRITE")?a.role.equals("VIEWER"):!a.role.equals(required)))throw new Problem(403,"forbidden");}
 Actor authenticate(String header){if(header==null||!header.matches("Bearer [A-Za-z0-9_-]{43}"))throw new Problem(401,"unauthorized");String hash=sha(header.substring(7));var rows=db.queryForList("SELECT s.user_id,s.organization_id,m.role,s.expires_at FROM app_session s JOIN membership m ON m.user_id=s.user_id AND m.organization_id=s.organization_id WHERE s.token_hash=? AND s.revoked_at IS NULL AND s.expires_at>UTC_TIMESTAMP(6)",hash);if(rows.size()!=1)throw new Problem(401,"unauthorized");var r=rows.getFirst();return new Actor(r.get("user_id").toString(),r.get("organization_id").toString(),r.get("role").toString(),hash,iso(r.get("expires_at")));}
 Actor current(Actor a){var sessions=db.queryForList("SELECT user_id FROM app_session WHERE token_hash=? AND user_id=? AND organization_id=? AND revoked_at IS NULL AND expires_at>UTC_TIMESTAMP(6) FOR UPDATE",a.hash,a.userId,a.organizationId);if(sessions.size()!=1)throw new Problem(401,"unauthorized");var rows=db.queryForList("SELECT role FROM membership WHERE user_id=? AND organization_id=? FOR UPDATE",a.userId,a.organizationId);if(rows.size()!=1)throw new Problem(403,"forbidden");return new Actor(a.userId,a.organizationId,rows.getFirst().get("role").toString(),a.hash,a.expiresAt);}
 Map<String,Object> session(Actor a){var r=db.queryForMap("SELECT u.display_name,o.name FROM app_user u JOIN organization o ON o.id=? WHERE u.id=?",a.organizationId,a.userId);return Map.of("userId",a.userId,"displayName",r.get("display_name"),"organizationId",a.organizationId,"organizationName",r.get("name"),"role",a.role,"expiresAt",a.expiresAt,"serverNow",Instant.now().toString());}
 static void fields(JsonNode b,String... allowed){if(b==null||!b.isObject())throw Problem.bad();Set<String> keys=Set.of(allowed);b.fieldNames().forEachRemaining(k->{if(!keys.contains(k))throw Problem.bad();});}
 static String text(JsonNode b,String key,int max,boolean optional){var v=b.get(key);if(v==null||v.isNull()){if(optional)return null;throw Problem.bad();}if(!v.isTextual())throw Problem.bad();String s=v.textValue().strip();if(s.isEmpty()&&optional)return null;if(s.isEmpty()||s.codePointCount(0,s.length())>max||s.chars().anyMatch(Character::isISOControl))throw Problem.bad();return s;}
 static int quantity(JsonNode b,String k,int max){var v=b.get(k);if(v==null||!v.isIntegralNumber()||!v.canConvertToInt()||v.intValue()<1||v.intValue()>max)throw Problem.bad();return v.intValue();}
 static Object canonical(JsonNode n){if(n.isObject()){Map<String,Object> m=new TreeMap<>();n.fields().forEachRemaining(e->m.put(e.getKey(),canonical(e.getValue())));return m;}if(n.isArray()){List<Object> l=new ArrayList<>();n.forEach(x->l.add(canonical(x)));return l;}if(n.isNull())return null;if(n.isTextual())return n.textValue();if(n.isBoolean())return n.booleanValue();return n.numberValue();}
 static String etag(long version){return "\"v"+version+"\"";}
 static void match(String h,long version){if(h==null)throw new Problem(428,"if_match_required");if(!h.matches("\"v[1-9][0-9]{0,17}\""))throw Problem.bad();if(!h.equals(etag(version)))throw new Problem(412,"stale_version");}
 <T>T transaction(Supplier<T> f){try{return tx.execute(s->f.get());}catch(CannotCreateTransactionException e){throw new Problem(503,"database_unavailable");}catch(TransactionException e){throw new Problem(503,"outcome_unknown");}catch(DataAccessException e){throw new Problem(503,"outcome_unknown");}}
 Reply command(Actor a,String key,String method,String path,String match,JsonNode body,String required,Function<Actor,Reply> action){
  uuid(key);String request;try{request=sha(method+"\n"+path+"\n"+Objects.toString(match,"")+"\n"+json.writeValueAsString(canonical(body)));}catch(Exception e){throw Problem.bad();}
  return transaction(()->{
   Actor active=current(a);role(active,required);
   var old=db.queryForList("SELECT request_sha,response_json,response_status,etag FROM idempotency_record WHERE organization_id=? AND user_id=? AND request_key=?",a.organizationId,a.userId,key);
   if(!old.isEmpty()){var o=old.getFirst();if(!request.equals(o.get("request_sha")))throw new Problem(409,"idempotency_conflict");try{return new Reply(((Number)o.get("response_status")).intValue(),visible(json.readValue(o.get("response_json").toString(),LinkedHashMap.class),active),(String)o.get("etag"),true);}catch(Exception e){throw new IllegalStateException("stored_reply_invalid");}}
   Reply r=action.apply(active);
   try{db.update("INSERT INTO idempotency_record VALUES(?,?,?,?,?,?,?,UTC_TIMESTAMP(6))",a.organizationId,a.userId,key,request,json.writeValueAsString(r.body),r.status,r.etag);}catch(com.fasterxml.jackson.core.JsonProcessingException e){throw new IllegalStateException("reply_encoding");}
   return new Reply(r.status(),visible(r.body(),active),r.etag(),r.replay());
  });
 }

 static final Map<String,String> TABLES=Map.of("WAREHOUSE","warehouse","LOCATION","location","ITEM","item","INBOUND","warehouse_document","OUTBOUND","warehouse_document");
 static String table(String type){String t=TABLES.get(type);if(t==null)throw Problem.bad();return t;}
 static boolean doc(String type){return type.equals("INBOUND")||type.equals("OUTBOUND");}
 static void active(Map<String,Object> r){if(r.get("archived_at")!=null)throw new Problem(409,"archived");}
 static boolean archived(Map<String,String> q){String v=q.getOrDefault("archived","false");if(!Set.of("true","false").contains(v))throw Problem.bad();return v.equals("true");}
 static Map<String,Object> visible(Map<String,Object> m,Actor a){return m;}
 long count(String sql,Object...args){return db.queryForObject(sql,Long.class,args);}
 void identity(Actor a,String id,String type){db.update("INSERT INTO resource_identity(id,organization_id,type,actor_id,created_at) VALUES(?,?,?,?,UTC_TIMESTAMP(6))",id,a.organizationId,type,a.userId);}
 void event(Actor a,String id,String type,String kind,long version,String from,String to){db.update("INSERT INTO resource_event VALUES(?,?,?,?,?,?,?,?,?,UTC_TIMESTAMP(6))",UUID.randomUUID().toString(),a.organizationId,id,type,a.userId,kind,from,to,version);}
 Map<String,Object> row(Actor a,String type,String id,boolean lock){
  uuid(id);if(lock){var base=db.queryForList("SELECT * FROM "+table(type)+" WHERE organization_id=? AND id=? AND type=? FOR UPDATE",a.organizationId,id,type);if(base.size()!=1)throw new Problem(404,"not_found");return row(a,type,id,false);}String select="SELECT m.*";String join="";
  if(type.equals("LOCATION")){select+=",w.code AS warehouse_code,w.name AS warehouse_name";join=" JOIN warehouse w ON w.id=m.warehouse_id AND w.organization_id=m.organization_id";}
  if(doc(type)){select+=",w.code AS warehouse_code,w.name AS warehouse_name,l.code AS staging_location_code,l.name AS staging_location_name";join=" JOIN warehouse w ON w.id=m.warehouse_id AND w.organization_id=m.organization_id JOIN location l ON l.id=m.staging_location_id AND l.organization_id=m.organization_id";}
  var list=db.queryForList(select+" FROM "+table(type)+" m"+join+" WHERE m.organization_id=? AND m.id=? AND m.type=?"+(lock?" FOR UPDATE":""),a.organizationId,id,type);
  if(list.size()!=1)throw new Problem(404,"not_found");return list.getFirst();
 }
 Map<String,Object> lockMaster(Actor a,String type,String id,boolean requireActive){var r=row(a,type,id,true);if(requireActive)active(r);return r;}
 static String name(String type){return type.equals("ITEM")?"sku":"code";}
 String archiveReason(Actor a,String type,Map<String,Object> r){
  if(r.get("archived_at")!=null)return"already_archived";String id=r.get("id").toString();
  if(doc(type))return Set.of("PUTAWAY","SHIPPED","CANCELLED").contains(r.get("status").toString())?null:"document_in_progress";
  if(type.equals("WAREHOUSE")){
   if(count("SELECT COUNT(*) FROM location WHERE organization_id=? AND warehouse_id=? AND archived_at IS NULL",a.organizationId,id)>0)return"active_locations";
   if(count("SELECT COUNT(*) FROM warehouse_document WHERE organization_id=? AND warehouse_id=? AND status NOT IN('PUTAWAY','SHIPPED','CANCELLED')",a.organizationId,id)>0)return"active_documents";
  }else{
   String col=type.equals("ITEM")?"item_id":"location_id";
   if(count("SELECT COUNT(*) FROM inventory_balance WHERE organization_id=? AND "+col+"=? AND (on_hand<>0 OR reserved<>0)",a.organizationId,id)>0)return"stock_not_zero";
   String sql=type.equals("ITEM")?"SELECT COUNT(*) FROM document_line x JOIN warehouse_document d ON d.id=x.document_id AND d.organization_id=x.organization_id WHERE x.organization_id=? AND x.item_id=? AND d.status NOT IN('PUTAWAY','SHIPPED','CANCELLED')":"SELECT COUNT(*) FROM warehouse_document d WHERE d.organization_id=? AND d.status NOT IN('PUTAWAY','SHIPPED','CANCELLED') AND (d.staging_location_id=? OR EXISTS(SELECT 1 FROM document_line x WHERE x.document_id=d.id AND x.organization_id=d.organization_id AND x.location_id=?))";
   long refs=type.equals("ITEM")?count(sql,a.organizationId,id):count(sql,a.organizationId,id,id);if(refs>0)return"active_documents";
  }return null;
 }
 Map<String,Object> view(Actor a,String type,Map<String,Object> r){
  Map<String,Object> m=new LinkedHashMap<>();m.put("id",r.get("id"));m.put("version",n(r,"version"));m.put("archivedAt",iso(r.get("archived_at")));m.put("createdAt",iso(r.get("created_at")));m.put("updatedAt",iso(r.get("updated_at")));
  if(doc(type)){m.put("type",type);m.put("reference",r.get("reference"));m.put("warehouseId",r.get("warehouse_id"));m.put("warehouseCode",r.get("warehouse_code"));m.put("warehouseName",r.get("warehouse_name"));m.put("stagingLocationId",r.get("staging_location_id"));m.put("stagingLocationCode",r.get("staging_location_code"));m.put("stagingLocationName",r.get("staging_location_name"));m.put("status",r.get("status"));m.put("lineCount",n(r,"line_count"));m.put("totalQuantity",n(r,"total_quantity"));m.put("allowedTransitions",allowed(a,type,r));}
  else{m.put(name(type),r.get(name(type)));m.put("name",r.get("name"));if(type.equals("ITEM"))m.put("unit","EA");if(type.equals("LOCATION")){m.put("warehouseId",r.get("warehouse_id"));m.put("warehouseCode",r.get("warehouse_code"));m.put("warehouseName",r.get("warehouse_name"));m.put("locationType",r.get("location_type"));}}
  String restoreWhy=!a.role.equals("MANAGER")?"forbidden":restoreReason(a,type,r);m.put("canRestore",restoreWhy==null);m.put("restoreBlockedReason",restoreWhy);String why=archiveReason(a,type,r);m.put("canArchive",why==null&&a.role.equals("MANAGER"));m.put("archiveBlockedReason",why);return m;
 }
 Map<String,Object> detail(Actor a,String type,String id){
  var m=view(a,type,row(a,type,id,false));
  if(doc(type)){List<Map<String,Object>> ls=new ArrayList<>();for(var l:lines(a,id)){Map<String,Object> v=new LinkedHashMap<>();v.put("itemId",l.get("item_id"));v.put("sku",l.get("sku"));v.put("itemName",l.get("item_name"));v.put("locationId",l.get("location_id"));v.put("locationCode",l.get("location_code"));v.put("locationName",l.get("location_name"));v.put("quantity",l.get("quantity"));ls.add(v);}m.put("lines",ls);}
  var ev=events(a,type,id,Map.of());m.put("events",ev.get("items"));m.put("eventsNextCursor",ev.get("nextCursor"));return m;
 }
 Reply createMaster(Actor a,String type,JsonNode b){
  role(a,"MANAGER");if(type.equals("LOCATION"))fields(b,"code","name","warehouseId","locationType");else fields(b,name(type),"name");
  String code=text(b,name(type),32,false),label=text(b,"name",120,false);if(!code.matches("[A-Z][A-Z0-9_-]{1,31}"))throw Problem.bad();
  String wh=null,locType=null;if(type.equals("LOCATION")){wh=text(b,"warehouseId",36,false);uuid(wh);lockMaster(a,"WAREHOUSE",wh,true);locType=text(b,"locationType",10,false);if(!Set.of("RECEIVING","STORAGE","DISPATCH").contains(locType))throw Problem.bad();}
  String id=UUID.randomUUID().toString();identity(a,id,type);
  try{if(type.equals("LOCATION"))db.update("INSERT INTO location(id,organization_id,warehouse_id,code,name,location_type,created_at,updated_at) VALUES(?,?,?,?,?,?,UTC_TIMESTAMP(6),UTC_TIMESTAMP(6))",id,a.organizationId,wh,code,label,locType);
   else db.update("INSERT INTO "+table(type)+"(id,organization_id,"+name(type)+",name,created_at,updated_at) VALUES(?,?,?,?,UTC_TIMESTAMP(6),UTC_TIMESTAMP(6))",id,a.organizationId,code,label);
  }catch(DuplicateKeyException ex){throw new Problem(409,"duplicate_code");}
  event(a,id,type,"CREATED",1,null,null);return new Reply(201,detail(a,type,id),etag(1),false);
 }
 Reply patch(Actor a,String type,String id,String h,JsonNode b){
  role(a,"MANAGER");fields(b,"name");String label=text(b,"name",120,false);
  if(type.equals("LOCATION")){var before=row(a,type,id,false);lockMaster(a,"WAREHOUSE",before.get("warehouse_id").toString(),true);}
  var r=row(a,type,id,true);active(r);match(h,n(r,"version"));long v=n(r,"version")+1;db.update("UPDATE "+table(type)+" SET name=?,version=?,updated_at=UTC_TIMESTAMP(6) WHERE organization_id=? AND id=?",label,v,a.organizationId,id);event(a,id,type,"UPDATED",v,null,null);return new Reply(200,detail(a,type,id),etag(v),false);
 }
 List<Map<String,Object>> lines(Actor a,String id){return db.queryForList("SELECT * FROM document_line WHERE organization_id=? AND document_id=? ORDER BY item_id,location_id",a.organizationId,id);}
 void lockInputs(Actor a,String warehouse,Collection<String> items,Collection<String> locations){
  for(String id:new TreeSet<>(locations)){var pre=row(a,"LOCATION",id,false);if(!warehouse.equals(pre.get("warehouse_id")))throw new Problem(409,"warehouse_mismatch");}lockMaster(a,"WAREHOUSE",warehouse,true);for(String id:new TreeSet<>(items))lockMaster(a,"ITEM",id,true);
  for(String id:new TreeSet<>(locations)){var r=lockMaster(a,"LOCATION",id,true);if(!warehouse.equals(r.get("warehouse_id")))throw new Problem(409,"warehouse_mismatch");}
 }
 List<String> allowed(Actor a,String type,Map<String,Object> r){
  if(a.role.equals("VIEWER")||r.get("archived_at")!=null)return List.of();String st=r.get("status").toString();
  if(type.equals("INBOUND"))return switch(st){case"DRAFT"->List.of("RECEIVED","CANCELLED");case"RECEIVED"->List.of("PUTAWAY");default->List.of();};
  return switch(st){case"DRAFT"->List.of("ALLOCATED","CANCELLED");case"ALLOCATED"->List.of("PICKED","CANCELLED");case"PICKED"->List.of("SHIPPED","CANCELLED");default->List.of();};
 }

 Reply createDocument(Actor a,String type,JsonNode b){
  role(a,"WRITE");fields(b,"reference","warehouseId","stagingLocationId","lines");String ref=text(b,"reference",80,false),wh=text(b,"warehouseId",36,false),stage=text(b,"stagingLocationId",36,false);uuid(wh);uuid(stage);
  var arr=b.get("lines");if(arr==null||!arr.isArray()||arr.isEmpty()||arr.size()>20)throw Problem.bad();
  TreeMap<String,Map<String,Object>> input=new TreeMap<>();Set<String> items=new TreeSet<>(),locations=new TreeSet<>();locations.add(stage);int total=0;
  for(var l:arr){fields(l,"itemId","locationId","quantity");String item=text(l,"itemId",36,false),loc=text(l,"locationId",36,false);uuid(item);uuid(loc);int q=quantity(l,"quantity",100000);total=Math.addExact(total,q);if(input.put(item+"|"+loc,Map.of("item",item,"location",loc,"quantity",q))!=null)throw new Problem(400,"duplicate_line");items.add(item);locations.add(loc);}
  if(total>2000000)throw Problem.bad();lockInputs(a,wh,items,locations);String stagingType=type.equals("INBOUND")?"RECEIVING":"DISPATCH";if(!row(a,"LOCATION",stage,false).get("location_type").equals(stagingType))throw new Problem(409,"location_type_mismatch");
  String id=UUID.randomUUID().toString();identity(a,id,type);db.update("INSERT INTO warehouse_document(id,organization_id,type,warehouse_id,staging_location_id,staging_type,reference,status,line_count,total_quantity,created_at,updated_at) VALUES(?,?,?,?,?,?,?,'DRAFT',?,?,UTC_TIMESTAMP(6),UTC_TIMESTAMP(6))",id,a.organizationId,type,wh,stage,stagingType,ref,input.size(),total);
  for(var l:input.values()){var item=row(a,"ITEM",l.get("item").toString(),false);var loc=row(a,"LOCATION",l.get("location").toString(),false);if(!loc.get("location_type").equals("STORAGE"))throw new Problem(409,"location_type_mismatch");
   db.update("INSERT INTO document_line(document_id,organization_id,warehouse_id,item_id,location_id,sku,item_name,location_code,location_name,quantity) VALUES(?,?,?,?,?,?,?,?,?,?)",id,a.organizationId,wh,item.get("id"),loc.get("id"),item.get("sku"),item.get("name"),loc.get("code"),loc.get("name"),l.get("quantity"));}
  event(a,id,type,"CREATED",1,null,"DRAFT");return new Reply(201,detail(a,type,id),etag(1),false);
 }
 Map<String,Object> balance(Actor a,String wh,String loc,String item){
  var rs=db.queryForList("SELECT * FROM inventory_balance WHERE organization_id=? AND location_id=? AND item_id=? FOR UPDATE",a.organizationId,loc,item);
  if(!rs.isEmpty())return rs.getFirst();String id=UUID.randomUUID().toString();db.update("INSERT INTO inventory_balance(id,organization_id,warehouse_id,location_id,item_id,created_at,updated_at) VALUES(?,?,?,?,?,UTC_TIMESTAMP(6),UTC_TIMESTAMP(6))",id,a.organizationId,wh,loc,item);return db.queryForMap("SELECT * FROM inventory_balance WHERE id=?",id);
 }
 Map<String,Map<String,Object>> balances(Actor a,String wh,Map<String,String[]> pairs){Map<String,Map<String,Object>> result=new TreeMap<>();for(var entry:new TreeMap<>(pairs).entrySet())result.put(entry.getKey(),balance(a,wh,entry.getValue()[0],entry.getValue()[1]));return result;}
 static String bk(String loc,String item){return loc+"|"+item;}
 void delta(Actor a,Map<String,Map<String,Object>> bs,String wh,String loc,String item,String document,String docType,String op,String kind,int q,int hand,int reserve,String note){
  var b=bs.get(bk(loc,item));long nh=n(b,"on_hand")+hand,nr=n(b,"reserved")+reserve;if(nh>1000000000L)throw new Problem(409,"stock_limit");if(nh<0||nr<0||nr>nh)throw new Problem(409,"stock_insufficient");
  db.update("UPDATE inventory_balance SET on_hand=?,reserved=?,version=version+1,updated_at=UTC_TIMESTAMP(6) WHERE organization_id=? AND id=?",nh,nr,a.organizationId,b.get("id"));
  db.update("INSERT INTO stock_journal VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,UTC_TIMESTAMP(6))",UUID.randomUUID().toString(),a.organizationId,op,wh,loc,item,b.get("id"),document,docType,a.userId,kind,q,hand,reserve,note);
  b.put("on_hand",nh);b.put("reserved",nr);b.put("version",n(b,"version")+1);
 }
 Reply transition(Actor a,String type,String id,String h,JsonNode b){
  role(a,"WRITE");fields(b,"toStatus");String to=text(b,"toStatus",12,false);var d=row(a,type,id,true);active(d);match(h,n(d,"version"));if(!allowed(a,type,d).contains(to))throw new Problem(409,"invalid_transition");
  String from=d.get("status").toString(),wh=d.get("warehouse_id").toString(),staging=d.get("staging_location_id").toString();var ls=lines(a,id);Set<String> items=new TreeSet<>(),locs=new TreeSet<>();locs.add(staging);for(var l:ls){items.add(l.get("item_id").toString());locs.add(l.get("location_id").toString());}lockInputs(a,wh,items,locs);
  Map<String,String[]> pairs=new TreeMap<>();
  if(!(to.equals("CANCELLED")&&from.equals("DRAFT")))for(var l:ls){String item=l.get("item_id").toString(),loc=l.get("location_id").toString();
   if(!to.equals("RECEIVED")&&!to.equals("SHIPPED"))pairs.put(bk(loc,item),new String[]{loc,item});
   if(!to.equals("ALLOCATED")&&!(to.equals("CANCELLED")&&from.equals("ALLOCATED")))pairs.put(bk(staging,item),new String[]{staging,item});
  }
  var bs=balances(a,wh,pairs);String op=UUID.randomUUID().toString();
  for(var l:ls){String item=l.get("item_id").toString(),loc=l.get("location_id").toString();int q=((Number)l.get("quantity")).intValue();
   switch(to){
    case"RECEIVED"->delta(a,bs,wh,staging,item,id,type,op,"RECEIPT",q,q,0,null);
    case"PUTAWAY"->{delta(a,bs,wh,staging,item,id,type,op,"PUTAWAY_OUT",q,-q,0,null);delta(a,bs,wh,loc,item,id,type,op,"PUTAWAY_IN",q,q,0,null);}
    case"ALLOCATED"->{var stock=bs.get(bk(loc,item));if(n(stock,"on_hand")-n(stock,"reserved")<q)throw new Problem(409,"stock_insufficient");delta(a,bs,wh,loc,item,id,type,op,"RESERVE",q,0,q,null);}
    case"PICKED"->{delta(a,bs,wh,loc,item,id,type,op,"PICK_OUT",q,-q,-q,null);delta(a,bs,wh,staging,item,id,type,op,"PICK_IN",q,q,q,null);}
    case"SHIPPED"->delta(a,bs,wh,staging,item,id,type,op,"SHIP",q,-q,-q,null);
    case"CANCELLED"->{if(from.equals("ALLOCATED"))delta(a,bs,wh,loc,item,id,type,op,"RELEASE",q,0,-q,null);else if(from.equals("PICKED")){delta(a,bs,wh,staging,item,id,type,op,"RETURN_OUT",q,-q,-q,null);delta(a,bs,wh,loc,item,id,type,op,"RETURN_IN",q,q,0,null);}}
    default->throw Problem.bad();
   }
  }
  long v=n(d,"version")+1;db.update("UPDATE warehouse_document SET status=?,version=?,updated_at=UTC_TIMESTAMP(6) WHERE organization_id=? AND id=?",to,v,a.organizationId,id);event(a,id,type,"TRANSITION",v,from,to);return new Reply(200,detail(a,type,id),etag(v),false);
 }
 Reply transfer(Actor a,String h,JsonNode b){
  role(a,"WRITE");fields(b,"warehouseId","itemId","fromLocationId","toLocationId","quantity","note");String wh=text(b,"warehouseId",36,false),item=text(b,"itemId",36,false),from=text(b,"fromLocationId",36,false),to=text(b,"toLocationId",36,false);for(String id:List.of(wh,item,from,to))uuid(id);if(from.equals(to))throw new Problem(400,"same_location");int q=quantity(b,"quantity",100000);String note=text(b,"note",200,true);
  lockInputs(a,wh,List.of(item),List.of(from,to));for(String id:List.of(from,to))if(!row(a,"LOCATION",id,false).get("location_type").equals("STORAGE"))throw new Problem(409,"location_type_mismatch");
  var bs=balances(a,wh,Map.of(bk(from,item),new String[]{from,item},bk(to,item),new String[]{to,item}));var source=bs.get(bk(from,item));match(h,n(source,"version"));if(n(source,"on_hand")-n(source,"reserved")<q)throw new Problem(409,"stock_insufficient");
  String op=UUID.randomUUID().toString();delta(a,bs,wh,from,item,null,null,op,"TRANSFER_OUT",q,-q,0,note);delta(a,bs,wh,to,item,null,null,op,"TRANSFER_IN",q,q,0,note);
  return new Reply(200,Map.of("id",op,"warehouseId",wh,"itemId",item,"fromLocationId",from,"toLocationId",to,"quantity",q,"fromVersion",n(bs.get(bk(from,item)),"version"),"toVersion",n(bs.get(bk(to,item)),"version")),null,false);
 }
 Reply archive(Actor a,String type,String id,String h,JsonNode b){
  role(a,"MANAGER");if(b!=null&&!b.isNull())fields(b);if(type.equals("LOCATION")){var r=row(a,type,id,false);lockMaster(a,"WAREHOUSE",r.get("warehouse_id").toString(),false);}
  var r=row(a,type,id,true);active(r);match(h,n(r,"version"));if(doc(type))lockMaster(a,"WAREHOUSE",r.get("warehouse_id").toString(),false);
  String why=archiveReason(a,type,r);if(why!=null)throw new Problem(409,why);long v=n(r,"version")+1;db.update("UPDATE "+table(type)+" SET archived_at=UTC_TIMESTAMP(6),version=?,updated_at=UTC_TIMESTAMP(6) WHERE organization_id=? AND id=?",v,a.organizationId,id);event(a,id,type,"ARCHIVED",v,(String)r.get("status"),(String)r.get("status"));return new Reply(200,detail(a,type,id),etag(v),false);
 }
 String deleteReason(Actor a,String type,Map<String,Object> r){
  if(r.get("archived_at")==null)return"not_archived";if(doc(type))return archiveReasonIgnoringArchived(r);
  String id=r.get("id").toString();if(type.equals("WAREHOUSE")&&count("SELECT COUNT(*) FROM location WHERE organization_id=? AND warehouse_id=?",a.organizationId,id)>0)return"child_locations";
  String col=type.equals("WAREHOUSE")?"warehouse_id":type.equals("LOCATION")?"location_id":"item_id";
  if(count("SELECT COUNT(*) FROM inventory_balance WHERE organization_id=? AND "+col+"=? AND (on_hand<>0 OR reserved<>0)",a.organizationId,id)>0)return"stock_not_zero";
  String refs=type.equals("WAREHOUSE")?"SELECT COUNT(*) FROM warehouse_document WHERE organization_id=? AND warehouse_id=?":type.equals("ITEM")?"SELECT COUNT(*) FROM document_line WHERE organization_id=? AND item_id=?":"SELECT COUNT(*) FROM warehouse_document d WHERE d.organization_id=? AND (d.staging_location_id=? OR EXISTS(SELECT 1 FROM document_line l WHERE l.organization_id=d.organization_id AND l.document_id=d.id AND l.location_id=?))";
  long n=type.equals("LOCATION")?count(refs,a.organizationId,id,id):count(refs,a.organizationId,id);if(n>0)return"historical_document_reference";
  if(count("SELECT COUNT(*) FROM stock_journal WHERE organization_id=? AND "+col+"=?",a.organizationId,id)>0)return"journal_history";return null;
 }
 static String archiveReasonIgnoringArchived(Map<String,Object> r){return Set.of("PUTAWAY","SHIPPED","CANCELLED").contains(r.get("status").toString())?null:"document_in_progress";}
 Map<String,Object> deletionPreview(Actor a,String type,String id){
  role(a,"MANAGER");var r=row(a,type,id,false);String col=type.equals("WAREHOUSE")?"warehouse_id":type.equals("LOCATION")?"location_id":"item_id";
  long ls=doc(type)?count("SELECT COUNT(*) FROM document_line WHERE organization_id=? AND document_id=?",a.organizationId,id):0,ev=count("SELECT COUNT(*) FROM resource_event WHERE organization_id=? AND resource_id=?",a.organizationId,id);
  long bal=doc(type)?0:count("SELECT COUNT(*) FROM inventory_balance WHERE organization_id=? AND "+col+"=?",a.organizationId,id),journal=doc(type)?count("SELECT COUNT(*) FROM stock_journal WHERE organization_id=? AND document_id=?",a.organizationId,id):0;String why=deleteReason(a,type,r);
  Map<String,Object> m=new LinkedHashMap<>();m.put("id",id);m.put("version",n(r,"version"));m.put("canDelete",why==null);m.put("blockedReason",why);m.put("deleteCounts",Map.of("masters",doc(type)?0:1,"documents",doc(type)?1:0,"lines",ls,"events",ev,"balances",bal));m.put("retainedJournalCount",journal);m.put("minimalIdentityRetained",true);return m;
 }
 Reply purge(Actor a,String type,String id,String h,JsonNode b){
  role(a,"MANAGER");if(b!=null&&!b.isNull())fields(b);uuid(id);if(count("SELECT COUNT(*) FROM resource_identity WHERE organization_id=? AND id=? AND type=? AND deleted_at IS NOT NULL",a.organizationId,id,type)>0)throw new Problem(410,"already_deleted");
  if(type.equals("LOCATION")){var pre=row(a,type,id,false);lockMaster(a,"WAREHOUSE",pre.get("warehouse_id").toString(),false);}
  var r=row(a,type,id,true);match(h,n(r,"version"));if(doc(type))lockMaster(a,"WAREHOUSE",r.get("warehouse_id").toString(),false);
  var preview=deletionPreview(a,type,id);if(!Boolean.TRUE.equals(preview.get("canDelete")))throw new Problem(409,preview.get("blockedReason").toString());
  long deletedLines=doc(type)?db.update("DELETE FROM document_line WHERE organization_id=? AND document_id=?",a.organizationId,id):0;
  long deletedEvents=db.update("DELETE FROM resource_event WHERE organization_id=? AND resource_id=?",a.organizationId,id),deletedBalances=0;
  if(!doc(type)){String col=type.equals("WAREHOUSE")?"warehouse_id":type.equals("LOCATION")?"location_id":"item_id";deletedBalances=db.update("DELETE FROM inventory_balance WHERE organization_id=? AND "+col+"=?",a.organizationId,id);}
  db.update("DELETE FROM "+table(type)+" WHERE organization_id=? AND id=?",a.organizationId,id);db.update("UPDATE resource_identity SET deleted_at=UTC_TIMESTAMP(6) WHERE organization_id=? AND id=?",a.organizationId,id);
  long journals=((Number)preview.get("retainedJournalCount")).longValue();db.update("INSERT INTO deletion_receipt VALUES(?,?,?,?,?,?,?,?,?,UTC_TIMESTAMP(6))",a.organizationId,id,type,a.userId,n(r,"version"),deletedLines,deletedEvents,deletedBalances,journals);
  try{db.update("UPDATE idempotency_record SET response_json=?,response_status=410,etag=NULL WHERE organization_id=? AND JSON_UNQUOTE(JSON_EXTRACT(response_json,'$.id'))=?",json.writeValueAsString(Map.of("id",id,"deleted",true)),a.organizationId,id);}catch(Exception ex){throw new IllegalStateException("receipt_encoding");}
  return new Reply(200,Map.of("id",id,"deleted",true,"deletedLines",deletedLines,"deletedEvents",deletedEvents,"deletedBalances",deletedBalances,"retainedJournalCount",journals),null,false);
 }

 final byte[] cursorKey=java.security.SecureRandom.getSeed(32);
 record Page(int limit,String time,String id,String context){}
 String sign(String s){try{var mac=javax.crypto.Mac.getInstance("HmacSHA256");mac.init(new javax.crypto.spec.SecretKeySpec(cursorKey,"HmacSHA256"));return Base64.getUrlEncoder().withoutPadding().encodeToString(mac.doFinal(s.getBytes(StandardCharsets.UTF_8)));}catch(Exception e){throw new IllegalStateException();}}
 Page page(Actor a,String resource,Map<String,String> q,Set<String> extra){
  Set<String> keys=new HashSet<>(Set.of("limit","cursor"));keys.addAll(extra);if(!keys.containsAll(q.keySet()))throw Problem.bad();int limit=20;try{if(q.containsKey("limit")){if(!q.get("limit").matches("[0-9]{1,2}"))throw Problem.bad();limit=Integer.parseInt(q.get("limit"));}if(limit<1||limit>50)throw Problem.bad();}catch(Exception e){throw Problem.bad();}
  Map<String,String> filters=new TreeMap<>(q);filters.remove("cursor");String context=sha(a.organizationId+"|"+resource+"|"+filters),time=null,id=null;
  if(q.containsKey("cursor"))try{String c=q.get("cursor");if(c.length()>600||!c.matches("[A-Za-z0-9_.-]+"))throw Problem.bad();String[] bits=c.split("\\.",-1);if(bits.length!=2||!MessageDigest.isEqual(sign(bits[0]).getBytes(StandardCharsets.US_ASCII),bits[1].getBytes(StandardCharsets.US_ASCII)))throw Problem.bad();String[] data=new String(Base64.getUrlDecoder().decode(bits[0]),StandardCharsets.UTF_8).split("\\|",-1);if(data.length!=3||!data[0].equals(context))throw Problem.bad();Instant t=Instant.parse(data[1]);int year=t.atOffset(ZoneOffset.UTC).getYear();if(year<1000||year>9999)throw Problem.bad();time=data[1];id=data[2];uuid(id);}catch(Exception e){throw Problem.bad();}
  return new Page(limit,time,id,context);
 }
 static void cutoff(StringBuilder sql,List<Object> args,Page p,String time,String id){if(p.time!=null){sql.append(" AND (").append(time).append("<? OR (").append(time).append("=? AND ").append(id).append("<?))");Timestamp t=Timestamp.from(Instant.parse(p.time));args.add(t);args.add(t);args.add(p.id);}}
 Map<String,Object> paged(List<Map<String,Object>> rows,Page p,String time,Function<Map<String,Object>,Map<String,Object>> mapper){
  boolean more=rows.size()>p.limit;var selected=rows.subList(0,Math.min(rows.size(),p.limit));String cursor=null;
  if(more){var last=selected.getLast();String raw=Base64.getUrlEncoder().withoutPadding().encodeToString((p.context+"|"+iso(last.get(time))+"|"+last.get("id")).getBytes(StandardCharsets.UTF_8));cursor=raw+"."+sign(raw);}
  Map<String,Object> m=new LinkedHashMap<>();m.put("items",selected.stream().map(mapper).toList());m.put("nextCursor",cursor);return m;
 }
 void filterId(Map<String,String> q,String key,String column,StringBuilder sql,List<Object> args){if(q.containsKey(key)){uuid(q.get(key));sql.append(" AND ").append(column).append("=?");args.add(q.get(key));}}
 Map<String,Object> list(Actor a,String type,Map<String,String> q){
  Set<String> extra=new HashSet<>(Set.of("archived"));if(doc(type))extra.addAll(Set.of("status","warehouseId"));else if(type.equals("LOCATION"))extra.addAll(Set.of("warehouseId","locationType"));else extra.add("q");
  Page p=page(a,type,q,extra);List<Object> args=new ArrayList<>();args.add(a.organizationId);args.add(type);String select="SELECT m.*",join="";
  if(type.equals("LOCATION")){select+=",w.code AS warehouse_code,w.name AS warehouse_name";join=" JOIN warehouse w ON w.id=m.warehouse_id AND w.organization_id=m.organization_id";}
  if(doc(type)){select+=",w.code AS warehouse_code,w.name AS warehouse_name,l.code AS staging_location_code,l.name AS staging_location_name";join=" JOIN warehouse w ON w.id=m.warehouse_id AND w.organization_id=m.organization_id JOIN location l ON l.id=m.staging_location_id AND l.organization_id=m.organization_id";}
  StringBuilder sql=new StringBuilder(select+" FROM "+table(type)+" m"+join+" WHERE m.organization_id=? AND m.type=? AND m.archived_at IS "+(archived(q)?"NOT NULL":"NULL"));
  filterId(q,"warehouseId","m.warehouse_id",sql,args);
  if(q.containsKey("status")){if(!Set.of("DRAFT","RECEIVED","PUTAWAY","ALLOCATED","PICKED","SHIPPED","CANCELLED").contains(q.get("status")))throw Problem.bad();sql.append(" AND m.status=?");args.add(q.get("status"));}
  if(q.containsKey("locationType")){if(!Set.of("RECEIVING","STORAGE","DISPATCH").contains(q.get("locationType")))throw Problem.bad();sql.append(" AND m.location_type=?");args.add(q.get("locationType"));}
  if(q.containsKey("q")){String search=q.get("q");if(search.codePointCount(0,search.length())>60||search.chars().anyMatch(Character::isISOControl))throw Problem.bad();String pattern="%"+search.strip().replace("!","!!").replace("%","!%").replace("_","!_")+"%";sql.append(" AND (m.name LIKE ? ESCAPE '!' OR m."+name(type)+" LIKE ? ESCAPE '!')");args.add(pattern);args.add(pattern);}
  cutoff(sql,args,p,"m.created_at","m.id");sql.append(" ORDER BY m.created_at DESC,m.id DESC LIMIT ?");args.add(p.limit+1);return paged(db.queryForList(sql.toString(),args.toArray()),p,"created_at",r->view(a,type,r));
 }
 Map<String,Object> events(Actor a,String type,String id,Map<String,String> q){
  row(a,type,id,false);Page p=page(a,"events/"+type+"/"+id,q,Set.of());List<Object> args=new ArrayList<>(List.of(a.organizationId,id,type));
  StringBuilder sql=new StringBuilder("SELECT e.*,u.display_name AS actor_name FROM resource_event e JOIN app_user u ON u.id=e.actor_id WHERE e.organization_id=? AND e.resource_id=? AND e.resource_type=?");cutoff(sql,args,p,"e.occurred_at","e.id");sql.append(" ORDER BY e.occurred_at DESC,e.id DESC LIMIT ?");args.add(p.limit+1);
  return paged(db.queryForList(sql.toString(),args.toArray()),p,"occurred_at",r->{Map<String,Object> m=new LinkedHashMap<>();for(String k:List.of("id","kind","version"))m.put(k,r.get(k));m.put("fromStatus",r.get("from_status"));m.put("toStatus",r.get("to_status"));m.put("actorId",r.get("actor_id"));m.put("actorName",r.get("actor_name"));m.put("occurredAt",iso(r.get("occurred_at")));return m;});
 }
 Map<String,Object> inventory(Actor a,Map<String,String> q){
  Page p=page(a,"inventory",q,Set.of("warehouseId","locationId","itemId"));List<Object> args=new ArrayList<>(List.of(a.organizationId));
  StringBuilder sql=new StringBuilder("SELECT b.*,w.code AS warehouse_code,w.name AS warehouse_name,l.code AS location_code,l.name AS location_name,l.location_type,i.sku,i.name AS item_name FROM inventory_balance b JOIN warehouse w ON w.id=b.warehouse_id AND w.organization_id=b.organization_id JOIN location l ON l.id=b.location_id AND l.organization_id=b.organization_id JOIN item i ON i.id=b.item_id AND i.organization_id=b.organization_id WHERE b.organization_id=?");
  filterId(q,"warehouseId","b.warehouse_id",sql,args);filterId(q,"locationId","b.location_id",sql,args);filterId(q,"itemId","b.item_id",sql,args);cutoff(sql,args,p,"b.created_at","b.id");sql.append(" ORDER BY b.created_at DESC,b.id DESC LIMIT ?");args.add(p.limit+1);
  return paged(db.queryForList(sql.toString(),args.toArray()),p,"created_at",r->{Map<String,Object> m=new LinkedHashMap<>();for(String[] pair:new String[][]{{"warehouseId","warehouse_id"},{"warehouseCode","warehouse_code"},{"warehouseName","warehouse_name"},{"locationId","location_id"},{"locationCode","location_code"},{"locationName","location_name"},{"locationType","location_type"},{"itemId","item_id"},{"sku","sku"},{"itemName","item_name"},{"onHand","on_hand"},{"reserved","reserved"},{"version","version"}})m.put(pair[0],r.get(pair[1]));m.put("available",n(r,"on_hand")-n(r,"reserved"));return m;});
 }
 Map<String,Object> journal(Actor a,Map<String,String> q){
  Page p=page(a,"journal",q,Set.of("warehouseId","locationId","itemId","documentId"));List<Object> args=new ArrayList<>(List.of(a.organizationId));
  StringBuilder sql=new StringBuilder("SELECT j.*,w.code AS warehouse_code,l.code AS location_code,i.sku,i.name AS item_name,u.display_name AS actor_name,r.deleted_at FROM stock_journal j JOIN warehouse w ON w.id=j.warehouse_id AND w.organization_id=j.organization_id JOIN location l ON l.id=j.location_id AND l.organization_id=j.organization_id JOIN item i ON i.id=j.item_id AND i.organization_id=j.organization_id JOIN app_user u ON u.id=j.actor_id LEFT JOIN resource_identity r ON r.organization_id=j.organization_id AND r.id=j.document_id WHERE j.organization_id=?");
  filterId(q,"warehouseId","j.warehouse_id",sql,args);filterId(q,"locationId","j.location_id",sql,args);filterId(q,"itemId","j.item_id",sql,args);filterId(q,"documentId","j.document_id",sql,args);cutoff(sql,args,p,"j.occurred_at","j.id");sql.append(" ORDER BY j.occurred_at DESC,j.id DESC LIMIT ?");args.add(p.limit+1);
  return paged(db.queryForList(sql.toString(),args.toArray()),p,"occurred_at",r->{Map<String,Object> m=new LinkedHashMap<>();for(String[] pair:new String[][]{{"id","id"},{"operationId","operation_id"},{"kind","kind"},{"quantity","quantity"},{"onHandDelta","on_hand_delta"},{"reservedDelta","reserved_delta"},{"warehouseId","warehouse_id"},{"warehouseCode","warehouse_code"},{"locationId","location_id"},{"locationCode","location_code"},{"itemId","item_id"},{"sku","sku"},{"itemName","item_name"},{"documentId","document_id"},{"documentType","document_type"},{"actorId","actor_id"},{"actorName","actor_name"},{"note","note"}})m.put(pair[0],r.get(pair[1]));m.put("documentDeleted",r.get("deleted_at")!=null);m.put("occurredAt",iso(r.get("occurred_at")));return m;});
 }
 boolean ready(){try{return Boolean.TRUE.equals(db.query("SELECT 1,(SELECT COUNT(*) FROM flyway_schema_history WHERE version IN('001','002','003') AND success=1),(SELECT COUNT(*) FROM flyway_schema_history WHERE version IS NOT NULL)",r->r.next()&&r.getInt(1)==1&&r.getInt(2)==3&&r.getInt(3)==3));}catch(Exception ex){return false;}}

 String restoreReason(Actor a,String type,Map<String,Object> r){
  if(r.get("archived_at")==null)return"not_archived";
  String id=r.get("id").toString();
  if(type.equals("LOCATION")||doc(type)){var w=row(a,"WAREHOUSE",r.get("warehouse_id").toString(),false);if(w.get("archived_at")!=null)return"parent_archived";}
  if(doc(type)){
   if(row(a,"LOCATION",r.get("staging_location_id").toString(),false).get("archived_at")!=null)return"location_archived";
   for(var l:lines(a,id)){if(row(a,"ITEM",l.get("item_id").toString(),false).get("archived_at")!=null)return"item_archived";if(row(a,"LOCATION",l.get("location_id").toString(),false).get("archived_at")!=null)return"location_archived";}
  }else{String code=name(type),sql="SELECT COUNT(*) FROM "+table(type)+" WHERE organization_id=? AND "+code+"=? AND id<>?";long duplicates=type.equals("LOCATION")?count(sql+" AND warehouse_id=?",a.organizationId,r.get(code),id,r.get("warehouse_id")):count(sql,a.organizationId,r.get(code),id);if(duplicates>0)return"identifier_conflict";}
  return null;
 }
 Reply restore(Actor a,String type,String id,String h,JsonNode b){
  role(a,"MANAGER");fields(b);if(type.equals("LOCATION")){var pre=row(a,type,id,false);lockMaster(a,"WAREHOUSE",pre.get("warehouse_id").toString(),false);}
  var r=row(a,type,id,true);match(h,n(r,"version"));if(r.get("archived_at")==null)throw new Problem(409,"not_archived");
  if(doc(type)){var ls=lines(a,id);Set<String> items=new TreeSet<>(),locations=new TreeSet<>();locations.add(r.get("staging_location_id").toString());for(var l:ls){items.add(l.get("item_id").toString());locations.add(l.get("location_id").toString());}lockMaster(a,"WAREHOUSE",r.get("warehouse_id").toString(),false);for(String item:items)lockMaster(a,"ITEM",item,false);for(String loc:locations)lockMaster(a,"LOCATION",loc,false);}
  String why=restoreReason(a,type,r);if(why!=null)throw new Problem(409,why);long v=n(r,"version")+1;
  db.update("UPDATE "+table(type)+" SET archived_at=NULL,version=?,updated_at=UTC_TIMESTAMP(6) WHERE organization_id=? AND id=?",v,a.organizationId,id);
  event(a,id,type,"RESTORED",v,(String)r.get("status"),(String)r.get("status"));return new Reply(200,detail(a,type,id),etag(v),false);
 }

}
