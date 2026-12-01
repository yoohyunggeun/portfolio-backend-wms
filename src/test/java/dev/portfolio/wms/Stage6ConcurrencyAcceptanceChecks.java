package dev.portfolio.wms;

import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.AbstractDataSource;
import org.springframework.jdbc.support.JdbcTransactionManager;
import javax.sql.DataSource;
import java.sql.*;
import java.nio.file.*;
import java.nio.channels.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Function;

/** Selected concurrency acceptance cases, on one new disposable tenant. No schema/trigger change. */
public final class Stage6ConcurrencyAcceptanceChecks {
    static final ObjectMapper JSON = new ObjectMapper().findAndRegisterModules()
        .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
        .enable(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION);
    static final List<String> TABLES=List.of("organization","app_user","membership","app_session","resource_identity","warehouse","location","item","inventory_balance","warehouse_document","document_line","stock_journal","resource_event","idempotency_record","deletion_receipt");
    static final Path OWNED = Path.of("evidence/stage6-concurrency-owned.safe.json");
    static final List<String> checks = new ArrayList<>();
    static JdbcTemplate root, main;
    static DataSource adminSource;
    static DemoService demo;
    static WmsService service;
    static WmsService.Actor admin, operator;
    static ObjectNode checkpoint;
    static String fixture, space, scope;
    static boolean cleaned, checkpointAccepted;
    static long purgeBlockedMillis;
    record Outcome(int status, Object result) {}
    interface Checked { void run() throws Exception; }
    static void ok(boolean value, String label) { if (!value) throw new AssertionError(label); checks.add(label); }
    static String id() { return UUID.randomUUID().toString(); }
    static ObjectNode object(String... fields) { var out=JSON.createObjectNode();for(int i=0;i<fields.length;i+=2)out.put(fields[i],fields[i+1]);return out; }
    static void regular(Path path) { for(Path at=path.toAbsolutePath();at!=null;at=at.getParent())if(Files.isSymbolicLink(at))throw new IllegalStateException("symlink_rejected"); }
    static void save() throws Exception {
        regular(OWNED);Path temp=Files.createTempFile(OWNED.getParent(),"concurrency-owned-",".tmp");
        try { Files.write(temp,JSON.writeValueAsBytes(checkpoint));try(var channel=FileChannel.open(temp,StandardOpenOption.WRITE)){channel.force(true);}
            Files.move(temp,OWNED,StandardCopyOption.ATOMIC_MOVE,StandardCopyOption.REPLACE_EXISTING);
        } finally { Files.deleteIfExists(temp); }
    }
    static void phase(String name,String status) throws Exception {
        if(!name.matches("[A-Z_]{1,80}")||!status.matches("[A-Z_]{1,40}"))throw new IllegalStateException("fixed_progress_label_required");
        if(checkpointAccepted){checkpoint.put("phase",name);save();}
        var progress=new LinkedHashMap<String,Object>();progress.put("status",status);progress.put("phase",name);
        progress.put("fixtureId",fixture);progress.put("checks",checks.size());progress.put("cases",List.copyOf(checks));
        progress.put("recordedAt",Instant.now().toString());progress.put("scope","selected native concurrency cases; no HTTP/PDF or whole campaign claim");
        String encoded=JSON.writerWithDefaultPrettyPrinter().writeValueAsString(progress);
        Files.writeString(Path.of("evidence/stage6-concurrency-progress.safe.json"),encoded);
        Path immutable=Path.of("evidence/stage6-concurrency-phase-"+name+"-"+status+".safe.json");regular(immutable);
        if(!Files.exists(immutable))Files.writeString(immutable,encoded,StandardOpenOption.CREATE_NEW);
    }
    static Object scalar(Object v) {
        if(v instanceof byte[] b)return HexFormat.of().formatHex(b);
        if(v instanceof Timestamp t)return t.toInstant().toString();
        if(v instanceof java.time.LocalDateTime t)return t.toString();
        if(v instanceof java.math.BigDecimal n)return n.toPlainString();return v;
    }
    static String projection() throws Exception {
        var all=new LinkedHashMap<String,List<String>>();
        for(String table:TABLES){var rows=new ArrayList<String>();for(var raw:root.queryForList("SELECT * FROM "+table)){
            var normalized=new TreeMap<String,Object>();raw.forEach((k,v)->normalized.put(k,scalar(v)));rows.add(JSON.writeValueAsString(normalized));
        }Collections.sort(rows);all.put(table,rows);}
        return WmsService.sha(JSON.writeValueAsString(all));
    }
    static void cleanup() throws Exception {
        if(!checkpointAccepted||checkpoint==null||!checkpoint.has("visitorHash"))return;
        String hash=checkpoint.path("visitorHash").asText();if(!hash.matches("[a-f0-9]{64}"))throw new IllegalStateException("owned_hash_required");
        var rows=demo.db.queryForList("SELECT id,scope_id,state FROM demo_space WHERE visitor_hash=?",hash);
        if(rows.isEmpty()){checkpoint.put("state","NO_ROW_OBSERVED");save();cleaned=true;return;}
        ok(rows.size()==1,"cleanup_unique_owned_generation");var row=rows.getFirst();String found=row.get("id").toString(),org=row.get("scope_id").toString();
        ok((space==null||space.equals(found))&&(scope==null||scope.equals(org)),"cleanup_exact_owned_space_scope");
        space=found;scope=org;WmsService.uuid(space);WmsService.uuid(scope);checkpoint.put("spaceId",space).put("scopeId",scope);save();
        demo.tx.execute(tx->{demo.control();var current=demo.db.queryForMap("SELECT * FROM demo_space WHERE id=? AND scope_id=? FOR UPDATE",space,scope);
            if(!"DELETED".equals(current.get("state")))demo.drain(current);return null;});demo.tick();
        ok("DELETED".equals(root.queryForObject("SELECT state FROM demo_space WHERE id=?",String.class,space)),"owned_tenant_deleted");
        checkpoint.put("state","DELETED");save();cleaned=true;
    }



    enum Fault { NONE, SECOND_JOURNAL, RECEIPT_INSERT }
    static volatile Fault fault=Fault.NONE;
    static final java.util.concurrent.atomic.AtomicInteger journalAttempts=new java.util.concurrent.atomic.AtomicInteger(),receiptFaults=new java.util.concurrent.atomic.AtomicInteger();
    static String warehouse,receiving,storageA,storageB,dispatch,item;
    static WmsService.Reply cmd(WmsService.Actor actor,String key,String method,String path,String tag,JsonNode body,String role,java.util.function.Function<WmsService.Actor,WmsService.Reply> fn){return service.command(actor,key,method,path,tag,body,role,fn);}
    static String resource(WmsService.Reply reply){return reply.body().get("id").toString();}
    static String segment(String type){return switch(type){case "INBOUND"->"inbounds";case "OUTBOUND"->"outbounds";case "ITEM"->"items";case "LOCATION"->"locations";default->throw new IllegalArgumentException();};}
    static WmsService.Reply master(String type,ObjectNode body,String key)throws Exception{var reply=cmd(admin,key,"POST","/api/v1/"+segment(type),null,body,"MANAGER",a->service.createMaster(a,type,body));((ArrayNode)checkpoint.get("masterIds")).add(resource(reply));save();return reply;}
    static Map<String,Object> line(String product,String location,int quantity){return Map.of("itemId",product,"locationId",location,"quantity",quantity);}
    static ObjectNode documentBody(String type,List<Map<String,Object>> lines){var body=object("reference","자기 원래 경합 검사","warehouseId",warehouse,"stagingLocationId",type.equals("INBOUND")?receiving:dispatch);body.set("lines",JSON.valueToTree(lines));return body;}
    static WmsService.Reply document(WmsService.Actor actor,String type,List<Map<String,Object>> lines)throws Exception{var body=documentBody(type,lines);var reply=cmd(actor,id(),"POST","/api/v1/"+segment(type),null,body,"WRITE",a->service.createDocument(a,type,body));((ArrayNode)checkpoint.get("documentIds")).add(resource(reply));save();return reply;}
    static WmsService.Reply move(WmsService.Actor actor,String type,WmsService.Reply old,String target,String key){String rid=resource(old);var body=object("toStatus",target);return cmd(actor,key,"POST","/api/v1/"+segment(type)+"/"+rid+"/transitions",old.etag(),body,"WRITE",a->service.transition(a,type,rid,old.etag(),body));}
    static WmsService.Reply archive(String type,WmsService.Reply old){String rid=resource(old);var body=JSON.createObjectNode();return cmd(admin,id(),"POST","/api/v1/"+segment(type)+"/"+rid+"/archive",old.etag(),body,"MANAGER",a->service.archive(a,type,rid,old.etag(),body));}
    static WmsService.Reply purge(String type,WmsService.Reply old,String key){String rid=resource(old);var body=JSON.createObjectNode();return cmd(admin,key,"DELETE","/api/v1/"+segment(type)+"/"+rid,old.etag(),body,"MANAGER",a->service.purge(a,type,rid,old.etag(),body));}
    static List<Outcome> race(Callable<Object> left,Callable<Object> right)throws Exception{try(var pool=Executors.newFixedThreadPool(2)){var gate=new CountDownLatch(1);var futures=new ArrayList<Future<Outcome>>();for(var call:List.of(left,right))futures.add(pool.submit(()->{gate.await();try{return new Outcome(200,call.call());}catch(Problem p){return new Outcome(p.status,null);}}));gate.countDown();return List.of(futures.get(0).get(12,TimeUnit.SECONDS),futures.get(1).get(12,TimeUnit.SECONDS));}}
    static long count(String sql,Object...args){return root.queryForObject(sql,Long.class,args);}
    static long balance(String location,String column){if(!Set.of("on_hand","reserved").contains(column))throw new IllegalArgumentException();return root.queryForObject("SELECT "+column+" FROM inventory_balance WHERE organization_id=? AND location_id=? AND item_id=?",Long.class,scope,location,item);}
    static void invariants(String label){
        ok(count("SELECT COUNT(*) FROM inventory_balance WHERE organization_id=? AND (on_hand<reserved OR reserved<0 OR on_hand>1000000000)",scope)==0,label+"_stock_bounds");
        ok(count("SELECT COUNT(*) FROM inventory_balance b WHERE b.organization_id=? AND (b.on_hand<>(SELECT COALESCE(SUM(j.on_hand_delta),0) FROM stock_journal j WHERE j.organization_id=b.organization_id AND j.balance_id=b.id) OR b.reserved<>(SELECT COALESCE(SUM(j.reserved_delta),0) FROM stock_journal j WHERE j.organization_id=b.organization_id AND j.balance_id=b.id))",scope)==0,label+"_journal_balance_exact");
        ok(count("SELECT COUNT(*) FROM inventory_balance b WHERE b.organization_id=? AND b.reserved<>(SELECT COALESCE(SUM(x.quantity),0) FROM document_line x JOIN warehouse_document d ON d.id=x.document_id AND d.organization_id=x.organization_id WHERE x.item_id=b.item_id AND d.organization_id=b.organization_id AND ((d.status='ALLOCATED' AND x.location_id=b.location_id) OR(d.status='PICKED' AND d.staging_location_id=b.location_id)))",scope)==0,label+"_reservation_document_exact");
    }
    static void rejected(int status,String label,Checked work)throws Exception{String before=projection();try{work.run();throw new AssertionError("expected_selected_rejection_missing");}catch(Problem p){ok(p.status==status,label);}ok(before.equals(projection()),label+"_all_fifteen_tables_exact");}
    static void run()throws Exception{
        ok(count("SELECT COUNT(*) FROM demo_space WHERE state<>'DELETED'")==0,"api_stopped_no_active_tenant");String baseline=projection();
        String visitor=Base64.getUrlEncoder().withoutPadding().encodeToString(java.security.SecureRandom.getSeed(32));checkpoint=object("kind","WMS_CONCURRENCY_ACCEPTANCE_OWNED_V1","fixtureId",fixture,"visitorHash",DemoService.sha(visitor),"state","PROVISIONING");checkpoint.putArray("masterIds");checkpoint.putArray("documentIds");checkpointAccepted=true;save();
        var request=object("visitorKey",visitor,"issuedAt",Instant.ofEpochMilli(System.currentTimeMillis()).toString(),"actorKey","managerA");var opened=demo.resolve(request);space=opened.get("spaceId").toString();scope=opened.get("scopeId").toString();checkpoint.put("spaceId",space).put("scopeId",scope).put("state","ACTIVE");save();admin=service.authenticate("Bearer "+opened.get("sessionToken"));var other=request.deepCopy();other.put("actorKey","operatorA");operator=service.authenticate("Bearer "+demo.resolve(other).get("sessionToken"));
        warehouse=root.queryForObject("SELECT id FROM warehouse WHERE organization_id=?",String.class,scope);item=root.queryForObject("SELECT id FROM item WHERE organization_id=?",String.class,scope);receiving=root.queryForObject("SELECT id FROM location WHERE organization_id=? AND location_type='RECEIVING'",String.class,scope);storageA=root.queryForObject("SELECT id FROM location WHERE organization_id=? AND location_type='STORAGE'",String.class,scope);dispatch=root.queryForObject("SELECT id FROM location WHERE organization_id=? AND location_type='DISPATCH'",String.class,scope);
        storageB=resource(master("LOCATION",object("warehouseId",warehouse,"code","RACE-B","name","자기 두번째 보관","locationType","STORAGE"),id()));String cleanKey=id();var cleanBody=object("sku","RACE-CLEAN","name","자기 참조 경합 품목");var clean=master("ITEM",cleanBody,cleanKey);
        var duplicate=documentBody("INBOUND",List.of(line(item,storageA,1),line(item,storageA,1)));rejected(400,"duplicate_same_item_location_pair_rejected",()->cmd(admin,id(),"POST","/api/v1/inbounds",null,duplicate,"WRITE",a->service.createDocument(a,"INBOUND",duplicate)));
        var tooLarge=documentBody("INBOUND",List.of(line(item,storageA,100001)));rejected(400,"line_quantity_above_limit_rejected",()->cmd(admin,id(),"POST","/api/v1/inbounds",null,tooLarge,"WRITE",a->service.createDocument(a,"INBOUND",tooLarge)));
        var wrongLocation=documentBody("INBOUND",List.of(line(item,receiving,1)));rejected(409,"nonstorage_line_rejected_after_header_work",()->cmd(admin,id(),"POST","/api/v1/inbounds",null,wrongLocation,"WRITE",a->service.createDocument(a,"INBOUND",wrongLocation)));
        var inbound=document(admin,"INBOUND",List.of(line(item,storageA,10),line(item,storageB,10)));inbound=move(admin,"INBOUND",inbound,"RECEIVED",id());move(admin,"INBOUND",inbound,"PUTAWAY",id());ok(balance(storageA,"on_hand")==10&&balance(storageB,"on_hand")==10,"same_item_different_location_pairs_preserved");invariants("initial_owned_stock");
        phase("OWNED_PREREQUISITES","IN_PROGRESS");
        var first=document(admin,"OUTBOUND",List.of(line(item,storageA,8),line(item,storageB,8)));var second=document(operator,"OUTBOUND",List.of(line(item,storageA,8),line(item,storageB,8)));var allocations=race(()->move(admin,"OUTBOUND",first,"ALLOCATED",id()),()->move(operator,"OUTBOUND",second,"ALLOCATED",id()));
        ok(allocations.stream().filter(x->x.status()==200).count()==1&&allocations.stream().filter(x->x.status()==409).count()==1,"distinct_actors_two_document_allocation_one_winner");ok(balance(storageA,"reserved")==8&&balance(storageB,"reserved")==8,"concurrent_allocation_exact_both_balances");invariants("allocation_race");
        var winner=(WmsService.Reply)allocations.stream().filter(x->x.status()==200).findFirst().orElseThrow().result();var loser=resource(winner).equals(resource(first))?second:first;move(admin,"OUTBOUND",winner,"CANCELLED",id());
        var mixed=document(admin,"OUTBOUND",List.of(line(item,storageA,4),line(item,storageB,4)));mixed=move(admin,"OUTBOUND",mixed,"ALLOCATED",id());mixed=move(admin,"OUTBOUND",mixed,"PICKED",id());var otherPicked=document(operator,"OUTBOUND",List.of(line(item,storageA,2)));otherPicked=move(operator,"OUTBOUND",otherPicked,"ALLOCATED",id());otherPicked=move(operator,"OUTBOUND",otherPicked,"PICKED",id());
        move(admin,"OUTBOUND",mixed,"CANCELLED",id());ok(balance(dispatch,"on_hand")==2&&balance(dispatch,"reserved")==2&&balance(storageB,"on_hand")==10&&balance(storageA,"on_hand")==8,"mixed_cancel_preserves_other_dispatch_reservation_and_sources");invariants("mixed_picked_cancel");
        final var picked=otherPicked;var ending=race(()->move(admin,"OUTBOUND",picked,"SHIPPED",id()),()->move(operator,"OUTBOUND",picked,"CANCELLED",id()));ok(ending.stream().filter(x->x.status()==200).count()==1&&ending.stream().filter(x->x.status()==412).count()==1,"ship_cancel_same_version_single_winner");var ended=(WmsService.Reply)ending.stream().filter(x->x.status()==200).findFirst().orElseThrow().result();ok(balance(dispatch,"on_hand")==0&&balance(dispatch,"reserved")==0&&balance(storageA,"on_hand")==("SHIPPED".equals(ended.body().get("status"))?8:10),"ship_cancel_exact_winner_stock");invariants("ship_cancel");
        phase("DOCUMENT_RACES","IN_PROGRESS");String allocateKey=id();journalAttempts.set(0);fault=Fault.SECOND_JOURNAL;
        try{rejected(503,"second_journal_insert_failure503",()->move(admin,"OUTBOUND",loser,"ALLOCATED",allocateKey));}finally{fault=Fault.NONE;}
        ok(journalAttempts.get()==2,"first_journal_executed_before_second_failure");var allocated=move(admin,"OUTBOUND",loser,"ALLOCATED",allocateKey);ok(allocated.status()==200&&balance(storageA,"reserved")==8&&balance(storageB,"reserved")==8,"same_original_key_full_two_line_reservation");String committed=projection();ok(move(admin,"OUTBOUND",loser,"ALLOCATED",allocateKey).replay()&&committed.equals(projection()),"same_key_no_duplicate_journal_or_balance");invariants("fault_recovered");
        phase("MIDLINE_ROLLBACK","IN_PROGRESS");final var cleanInitial=clean;var parent=race(()->archive("ITEM",cleanInitial),()->document(operator,"OUTBOUND",List.of(line(resource(cleanInitial),storageA,1))));ok(parent.stream().filter(x->x.status()==200).count()==1&&parent.stream().filter(x->x.status()==409).count()==1,"parent_archive_new_reference_exact_one_winner");
        if(parent.get(0).status()==200)clean=(WmsService.Reply)parent.get(0).result();else{var child=(WmsService.Reply)parent.get(1).result();child=move(operator,"OUTBOUND",child,"CANCELLED",id());child=archive("OUTBOUND",child);purge("OUTBOUND",child,id());clean=archive("ITEM",cleanInitial);}
        final var archived=clean;String deleteKey=id();receiptFaults.set(0);fault=Fault.RECEIPT_INSERT;
        try{rejected(503,"post_header_delete_receipt_failure503",()->purge("ITEM",archived,deleteKey));}finally{fault=Fault.NONE;}
        ok(receiptFaults.get()==1,"fixed_receipt_fault_once");var deleted=purge("ITEM",archived,deleteKey);ok(deleted.status()==200&&count("SELECT COUNT(*) FROM item WHERE organization_id=? AND id=?",scope,resource(clean))==0&&count("SELECT COUNT(*) FROM deletion_receipt WHERE organization_id=? AND resource_id=?",scope,resource(clean))==1,"same_original_purge_key_one_receipt_no_header");
        var oldReply=cmd(admin,cleanKey,"POST","/api/v1/items",null,cleanBody,"MANAGER",a->{throw new AssertionError("old_create_reexecuted");});ok(oldReply.status()==410&&oldReply.body().keySet().equals(Set.of("id","deleted"))&&Boolean.TRUE.equals(oldReply.body().get("deleted")),"old_master_reply_scrubbed_minimal");ok(purge("ITEM",archived,deleteKey).replay(),"purge_original_key_replays");
        for(var reply:root.queryForList("SELECT request_key,response_status,response_json,etag FROM idempotency_record WHERE organization_id=? AND JSON_UNQUOTE(JSON_EXTRACT(response_json,'$.id'))=?",scope,resource(clean))){if(deleteKey.equals(reply.get("request_key")))continue;var body=JSON.readTree(reply.get("response_json").toString());if(((Number)reply.get("response_status")).intValue()!=410||body.size()!=2||!body.path("deleted").asBoolean()||reply.get("etag")!=null)throw new AssertionError("prior_master_reply_unscrubbed");}checks.add("all_prior_master_replies_scrubbed");
        phase("PARENT_AND_PURGE_FAULT","IN_PROGRESS");cleanup();ok(baseline.equals(projection()),"original_fifteen_tables_exact_after_cleanup");phase("CLEANED","SELECTED_CASES_PASS");Files.writeString(Path.of("evidence/stage6-concurrency-acceptance.safe.json"),JSON.writerWithDefaultPrettyPrinter().writeValueAsString(Map.of("result","PASS","checks",checks.size(),"cases",checks,"newTenant",1,"newMasterRecords",2,"maximumNewDocuments",6,"actualNewDocuments",checkpoint.path("documentIds").size(),"ddlTriggersOrCountersChanged",false,"scope","selected original WMS race and fault acceptance only; no full UI HTTP admission ACK or whole campaign claim")));
    }
    static DataSource bounded(DataSource source){return new AbstractDataSource(){public Connection getConnection()throws SQLException{Connection actual=source.getConnection();try(var s=actual.createStatement()){s.execute("SET SESSION innodb_lock_wait_timeout=2");}
        return (Connection)java.lang.reflect.Proxy.newProxyInstance(Connection.class.getClassLoader(),new Class[]{Connection.class},(proxy,method,args)->{try{Object result=method.invoke(actual,args);if(method.getName().equals("prepareStatement")&&args!=null&&args[0] instanceof String sql&&result instanceof PreparedStatement statement){String fixed=sql.stripLeading().toUpperCase(Locale.ROOT);if(fixed.startsWith("INSERT INTO STOCK_JOURNAL")||fixed.startsWith("INSERT INTO DELETION_RECEIPT"))return java.lang.reflect.Proxy.newProxyInstance(PreparedStatement.class.getClassLoader(),new Class[]{PreparedStatement.class},(p,m,a)->{if(m.getName().equals("executeUpdate")){if(fault==Fault.SECOND_JOURNAL&&fixed.startsWith("INSERT INTO STOCK_JOURNAL")&&journalAttempts.incrementAndGet()==2)throw new SQLTransientException("owned_second_journal_fault","45000");if(fault==Fault.RECEIPT_INSERT&&fixed.startsWith("INSERT INTO DELETION_RECEIPT")){receiptFaults.incrementAndGet();throw new SQLTransientException("owned_receipt_fault","45000");}}try{return m.invoke(statement,a);}catch(java.lang.reflect.InvocationTargetException e){throw e.getCause();}});}return result;}catch(java.lang.reflect.InvocationTargetException e){throw e.getCause();}});
    }public Connection getConnection(String u,String p)throws SQLException{throw new SQLFeatureNotSupportedException();}};}
    public static void main(String[] args) throws Exception {
        boolean cleanupOnly=args.length==1&&"--cleanup-owned".equals(args[0]);if(!(args.length==0||cleanupOnly))throw new IllegalArgumentException("fixed_mode_only");
        Stage6Fixture.run();regular(OWNED);if(!cleanupOnly&&Files.exists(OWNED))throw new IllegalStateException("existing_checkpoint_cleanup_only");
        var runtime=bounded(Stage6Fixture.runtime());adminSource=Stage6Fixture.admin();root=new JdbcTemplate(adminSource);main=new JdbcTemplate(runtime);fixture=RuntimeConfig.value("FIXTURE_ID");
        var managerTx=new JdbcTransactionManager(runtime);demo=new DemoService(main,managerTx,JSON);demo.timer.shutdownNow();demo.timer.awaitTermination(3,TimeUnit.SECONDS);
        service=new WmsService(main,managerTx,JSON);
        Path lockPath=Path.of("evidence/stage6-concurrency-owned.lock");regular(OWNED);regular(lockPath);try(var channel=FileChannel.open(lockPath,StandardOpenOption.CREATE,StandardOpenOption.WRITE);var lock=channel.tryLock()){
            if(lock==null)throw new IllegalStateException("single_owned_test_worker_required");
            try {if(cleanupOnly){if(!Files.isRegularFile(OWNED)||Files.size(OWNED)>65536)throw new IllegalStateException("bounded_owned_checkpoint_required");checkpoint=(ObjectNode)JSON.readTree(Files.readAllBytes(OWNED));
                    ok("WMS_CONCURRENCY_ACCEPTANCE_OWNED_V1".equals(checkpoint.path("kind").asText())&&fixture.equals(checkpoint.path("fixtureId").asText()),"cleanup_same_fixed_fixture_checkpoint");
                    ok(checkpoint.path("visitorHash").asText().matches("[a-f0-9]{64}")&&checkpoint.path("masterIds").isArray()&&checkpoint.path("masterIds").size()<=2&&checkpoint.path("documentIds").isArray()&&checkpoint.path("documentIds").size()<=6,"cleanup_checkpoint_hash_and_bounded_ids");
                    checkpointAccepted=true;
                    space=checkpoint.path("spaceId").asText(null);scope=checkpoint.path("scopeId").asText(null);cleanup();System.out.println("WMS_CONCURRENCY_OWNED_CLEANUP_ONLY");
                }else run();
            }catch(Throwable failure){String label=failure.getMessage()!=null&&failure.getMessage().matches("[a-z0-9_]{1,150}")?failure.getMessage():"private_details_suppressed";
                if(checkpointAccepted)try{phase(checkpoint.path("phase").asText("STOPPED"),"FAIL");}catch(Exception ignored){/* Preserve original failure; cleanup remains independent. */}
                System.err.println("WMS_CONCURRENCY_STOP label="+label+" completedAssertions="+checks.size());throw new IllegalStateException("concurrency_acceptance_failed");
            }finally{try{if(!cleaned)cleanup();}finally{demo.stop();}}
        }
    }
}
