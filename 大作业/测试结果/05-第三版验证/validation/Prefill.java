package validation;
import java.util.*;
import java.nio.file.*;
import java.util.concurrent.atomic.*;
import io.netty.channel.*;
import ripple.common.entity.*;
import ripple.common.storage.Storage;
import ripple.common.storage.MessageService;
import ripple.common.storage.sqlite.SqliteStorage;
import ripple.common.storage.sqlite.SqliteMessageService;
import ripple.common.tcp.message.SyncRequest;
import ripple.server.core.Node;
import ripple.server.core.overlay.tree.TreeOverlay;
import ripple.client.RippleClient;
import java.lang.reflect.*;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;

/* Count calls to the real SQLite message service made synchronously by one
   Tracker.retry(). No production code edits or simulated database replies. */
public class Prefill extends Lab {
    final AtomicLong reads=new AtomicLong();
    volatile Thread measuring;
    volatile UUID last;
    final AtomicLong closes=new AtomicLong();
    final ThreadLocal<Boolean> querying=new ThreadLocal<>();
    final ThreadLocal<PreparedStatement> opened=new ThreadLocal<>();
    // The original getter closes its ResultSet but leaves the statement open. Track
    // the statement made by this getter only, and close it at the call boundary.
    // No caching, fake rows, substitute SQL or changes to the three source trees.
    void monitorStatements(SqliteStorage db){
        Connection raw=db.getConnection();
        Connection proxy=(Connection)Proxy.newProxyInstance(Connection.class.getClassLoader(),new Class[]{Connection.class},(p,m,a)->{
            try{
                Object out=m.invoke(raw,a);
                if(out instanceof PreparedStatement q && Boolean.TRUE.equals(querying.get()))opened.set(q);
                return out;
            }catch(InvocationTargetException e){throw e.getCause();}
        });
        try {
            Field ref=SqliteStorage.class.getDeclaredField("connection");
            ref.setAccessible(true);ref.set(db,proxy);
        }catch(ReflectiveOperationException e){throw new RuntimeException(e);}
    }
    final class Observed extends Node {
        Storage view;
        Observed(int branch){
            super(1,new TreeOverlay(branch),"n1.db",HOST,PORT+1,0);
            Storage raw=super.getStorage();
            monitorStatements((SqliteStorage)raw);
            MessageService measured=new SqliteMessageService((SqliteStorage)raw){
                @Override public AbstractMessage getMessageByUuid(UUID id){
                    if(Thread.currentThread()==measuring)reads.incrementAndGet();
                    querying.set(true);
                    try{return super.getMessageByUuid(id);}
                    finally{
                        querying.remove();
                        var statement=opened.get();opened.remove();
                        check(statement!=null,"missing measured JDBC statement");
                        try{statement.close();}
                        catch(SQLException e){throw new RuntimeException(e);}
                        if(Thread.currentThread()==measuring)closes.incrementAndGet();
                    }
                }
            };
            view=(Storage)Proxy.newProxyInstance(Storage.class.getClassLoader(),new Class[]{Storage.class},(p,m,a)->{
                if(m.getName().equals("getMessageService"))return measured;
                try{return m.invoke(raw,a);}catch(InvocationTargetException e){throw e.getCause();}
            });
        }
        @Override public Storage getStorage(){return view==null?super.getStorage():view;}
    }
    @Override Node makeNode(int i,int branch){return i==1?new Observed(branch):super.makeNode(i,branch);}
    @Override boolean intercept(int here,int other,ChannelHandlerContext ctx,Object msg){
        if(here==2&&other==1&&msg instanceof SyncRequest r)last=r.getMessageUuid();
        return false;
    }
    void sample(int n)throws Exception{
        var all=nodes[1].getStorage().getAckService().getAllAcks();
        check(all.size()==n && all.stream().allMatch(a->a.getAckNodes().containsAll(List.of(1,2,3))),"confirmation count");
        quiesce();long before=get("wire");
        reads.set(0);closes.set(0);
        measuring=Thread.currentThread();long t=System.nanoTime();
        nodes[1].getTracker().retry();
        long elapsed=System.nanoTime()-t;measuring=null;
        quiesce();
        report("idleRetry","confirmed",n,"messageReads",reads.get(),"closedQueries",closes.get(),"peerBytesAdded",get("wire")-before,"elapsedUs",elapsed/1000);
        check(reads.get()==closes.get(),"closed statements");
        check(get("wire")==before,"unexpected retries");
    }
    void snapshot(Path dest,int n)throws Exception{
        quiesce();
        Path staging=Files.createTempDirectory(dest,"pending-");
        for(int i=1;i<=3;i++){
            Path file=staging.resolve("n"+i+".db");
            try(Connection con=java.sql.DriverManager.getConnection("jdbc:sqlite:n"+i+".db");
                PreparedStatement s=con.prepareStatement("VACUUM INTO ?")){
                s.setString(1,file.toString()); s.execute();
            }
        }
        Files.move(staging,dest.resolve("n"+n),StandardCopyOption.ATOMIC_MOVE);
        report("saved","confirmed",n);
    }
    void restore(Path dest,int n,Path source)throws Exception{
        guard();
        for(int i=1;i<=3;i++){
            String filename="n"+i+".db";
            Files.copy(dest.resolve("n"+n).resolve(filename),Path.of(filename));
        }
        start(1);
        Map<String,String> want=new HashMap<>();
        try(var f=Files.newBufferedReader(source)){
            f.readLine();
            for(int i=1;i<=n;i++){
                String[] parts=f.readLine().split("\\t",4);
                check(APP.equals(parts[1]) && parts[2].equals("testKey-"+i),"restore input");
                want.put(parts[2],parts[3]);
            }
        }
        var acks=nodes[1].getStorage().getAckService().getAllAcks();
        check(acks.size()==n,"snapshot ack count");
        for(var a:acks){
            UUID uuid=a.getMessageUuid();String key=null;
            for(int i=1;i<=3;i++){
                var row=nodes[i].getStorage().getMessageService().getMessageByUuid(uuid);
                check(row instanceof UpdateMessage u && APP.equals(row.getApplicationName()) &&
                    u.getValue().equals(want.get(row.getKey())) &&
                    (key==null||key.equals(row.getKey())),"snapshot payload");
                key=row.getKey();
            }
            check(want.remove(key)!=null,"duplicate key");
        }
        check(want.isEmpty(),"snapshot missing key");
        report("restored","confirmed",n,"copies",3*n);sample(n);
    }
    void test(String[] args)throws Exception{
        int limit=Integer.parseInt(args[1]);
        boolean save=args.length>2 && args[2].equals("save");
        Path dest=args.length>2?Path.of(args[3]):null;
        if(args.length>2 && args[2].equals("load")){restore(dest,limit,Path.of(args[0]));return;}
        start(1);
        RippleClient c=new RippleClient(List.of(peers.get(0)),"pub.db",HOST){
            @Override public void systemInfo(int id){}
        };
        check(c.start(),"client");
        Channel link=c.findOrConnectToServer(APP,"testKey-1");until(link::isActive,"publisher",3000);
        Set<UUID> ids=new HashSet<>();Set<String> keys=new HashSet<>();
        int n=0;long t0=System.nanoTime();
        try(var file=Files.newBufferedReader(Path.of(args[0]))){
            file.readLine();
            for(String line;(line=file.readLine())!=null&&n<limit;){
                String[] parts=line.split("\t",4);
                String k=parts[2],v=parts[3];
                check(k.equals("testKey-"+(n+1))&&APP.equals(parts[1])&&v.length()==1024,"preparation row");
                last=null;long before=get("rxAckReply"),sync=get("rxSUCCESS");
                c.put(APP,k,v);
                until(()->last!=null&&get("rxAckReply")==before+1&&get("rxSUCCESS")==sync+2,"delivery",8000);
                UUID u=last;check(complete(u)&&replicated(u)&&ids.add(u)&&keys.add(k),"unique confirmed");
                for(int i=1;i<=3;i++){
                    var row=nodes[i].getStorage().getMessageService().getMessageByUuid(u);
                    check(row instanceof UpdateMessage update&&k.equals(row.getKey())&&v.equals(update.getValue()),"payload");
                }
                n++;
                if(List.of(10,100,250,500,1000).contains(n)){if(save)snapshot(dest,n);else sample(n);}
                if(n%100==0)report("progress","keys",n,"ms",(System.nanoTime()-t0)/1000000);
            }
        }
        report("prefill","rows",n,"confirmed",ids.size(),"wire",get("wire"),"ack",get("ack21"),"sync",get("sync12")+get("sync23"),"self",get("selfAck"));
        check(n==limit&&ids.size()==limit&&get("selfAck")==0&&get("ack21")==limit,"setup input");
    }
    public static void main(String[] args){run(()->new Prefill().test(args));}
}
