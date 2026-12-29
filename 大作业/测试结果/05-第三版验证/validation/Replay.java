package validation;
import io.netty.channel.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.locks.LockSupport;
import java.io.*;
import ripple.common.entity.*;
import ripple.common.tcp.message.SyncRequest;
import ripple.client.RippleClient;

/* Low-rate differential replay; measure only inter-server frames, verify the subscriber as well. */
public class Replay extends Lab {
    volatile UUID last;
    RippleClient[] writers=new RippleClient[3];
    RippleClient reader;
    final HashSet<UUID> unique=new HashSet<>();
    final ArrayList<Long> observed=new ArrayList<>();
    @Override boolean intercept(int here,int other,ChannelHandlerContext ctx,Object msg){
        if(here==2&&other==1&&msg instanceof SyncRequest r)last=r.getMessageUuid();
        return false;
    }
    RippleClient client(int index,int host)throws Exception{
        RippleClient c=new RippleClient(List.of(peers.get(host-1)),"c"+index+".db",HOST);
        check(c.start(),"start client");
        // The workload has a fixed publisher/server mapping; no load balancing.
        c.getWorkingThread().interrupt();c.getWorkingThread().join(1200);
        return c;
    }
    void openClients()throws Exception{
        for(int i=0;i<writers.length;i++){
            RippleClient c=writers[i]=client(i,1);
            Channel conn=c.findOrConnectToServer(APP,"test");
            until(conn::isActive,"publisher channel",3000);
        }
        reader=client(3,3);
        reader.subscribe(APP,"test");
        until(()->nodes[3].getApiServer().findChannel(HOST,reader.getApiPort())!=null,"subscription",4000);
    }
    record Sample(UUID u,long micros,long bytes){}
    int visibilityMiss,rawVerified,waits;
    boolean guarded;
    long previousTS=-1,maxTS=-1,nonIncreasing=0;
    void raw(AbstractMessage m,String kind,String value,UUID base){
        check(m!=null,"missing raw row");
        if(kind.equals("put"))check(m instanceof UpdateMessage x && value.equals(x.getValue()),"raw put");
        else if(kind.equals("delete"))check(m instanceof DeleteMessage,"raw delete");
        else check(m instanceof IncrementalUpdateMessage x && value.equals(x.getValue()) && base.equals(x.getBaseMessageUuid()) && Constants.ATOMIC_OPERATION_ADD_ENTRY.equals(x.getAtomicOperation()),"raw delta");
    }
    Sample send(int publisher,String value,String kind,UUID base,String expected)throws Exception{
        if(guarded&&System.currentTimeMillis()<=maxTS){
            waits++;
            until(()->System.currentTimeMillis()>maxTS,"clock catching up",5000);
        }
        long t0=System.nanoTime(),w=get("wire"),r=get("rxAckReply"),s=get("rxSUCCESS");
        last=null;
        RippleClient c=writers[publisher%writers.length];
        if(kind.equals("put"))c.put(APP,"test",value);
        else if(kind.equals("delete"))c.delete(APP,"test");
        else c.incrementalUpdate(APP,"test",base,Constants.ATOMIC_OPERATION_ADD_ENTRY,value);
        until(()->last!=null&&get("rxAckReply")>=r+1&&get("rxSUCCESS")>=s+2,"server responses "+unique.size(),6000);
        UUID u=last;
        until(()->reader.getStorage().getMessageService().exist(u),"subscriber "+unique.size(),4000);
        check(unique.add(u),"new UUID");
        check(complete(u)&&replicated(u),"all 3 stored "+u);
        long us=(System.nanoTime()-t0)/1000;
        var newest=nodes[1].getStorage().getMessageService().getMessageByUuid(u);
        long stamp=newest.getLastUpdate().getTime();
        if(stamp<=previousTS)nonIncreasing++;
        for(int i=1;i<=3;i++)raw(nodes[i].getStorage().getMessageService().getMessageByUuid(u),kind,value,base);
        raw(reader.getStorage().getMessageService().getMessageByUuid(u),kind,value,base);rawVerified++;
        boolean visible=true;
        for(int i=1;i<=3;i++){
            String actual=read(i,"test");
            if(!Objects.equals(expected,actual)){
                visible=false;
                report("mismatch","node",i,"stamp",stamp,"previousTS",previousTS,"maxTS",maxTS,"wall",System.currentTimeMillis(),"expected",head(expected),"actual",head(actual),"uuid",u.toString());
                for(var prev:nodes[i].getStorage().getMessageService().findMessages(APP,"test"))
                    report("history","uuid",prev.getUuid(),"time",prev.getLastUpdate().getTime(),"content",prev instanceof UpdateMessage x?head(x.getValue()):prev.getType());
                check(stamp<=maxTS,"unexpected value on server "+i+" with newer timestamp");
            }
        }
        String sub=reader.getWithValue(APP,"test").getValue();
        if(!Objects.equals(expected,sub)){
            visible=false;report("mismatch","node","subscriber","stamp",stamp,"previousTS",previousTS,"maxTS",maxTS,"expected",head(expected),"actual",head(sub));
            check(stamp<=maxTS,"unexpected subscriber value with newer timestamp");
        }
        if(!visible)visibilityMiss++;
        previousTS=stamp;maxTS=Math.max(stamp,maxTS);
        return new Sample(u,us,get("wire")-w);
    }
    static String head(String v){return v==null?"null":v.length()+"-"+v.substring(0,Math.min(v.length(),26));}
    static void pace(long target){
        while(target>System.nanoTime())LockSupport.parkNanos(Math.min(20000000L,target-System.nanoTime()));
    }
    long pct(double q){return observed.get((int)Math.ceil(observed.size()*q)-1);}
    void test(String[] args)throws Exception{
        guarded=args.length>3&&args[3].equals("guard");
        start(1);openClients();
        for(int i=0;i<3;i++)send(i,"0 0 1700000000000 seed="+i+";","put",null,"0 0 1700000000000 seed="+i+";");
        quiesce();metrics.clear();unique.clear();check(visibilityMiss==0,"warm-up visibility");rawVerified=0;nonIncreasing=0;
        Path file=Path.of(args[0]);boolean sizes=file.getFileName().toString().equals("sizes.tsv");
        double speed=Double.parseDouble(args[1]);int limit=Integer.parseInt(args[2]);
        int n=0,skipped=0,late=0,del=0,adds=0;
        long first=-1,t0=0,total=0;
        List<String> bases=new ArrayList<>();
        Map<String,List<Long>> groups=new LinkedHashMap<>();
        try(var rd=Files.newBufferedReader(file)){
            check(rd.readLine().startsWith("publisher\t"),"header");
            for(String line;(line=rd.readLine())!=null &&(limit==0||n<limit);){
                String[] parts=line.split("\t",4);int pub=Integer.parseInt(parts[0]);String key=parts[2],v=parts[3];
                check(APP.equals(parts[1]),"application");
                if(!sizes&&!key.equals("test")){skipped++;continue;}
                long elapsed=sizes?0:Long.parseLong(v.substring(0,v.indexOf(' ')));
                if(first<0){first=elapsed;t0=System.nanoTime();}
                if(speed>0&&!sizes){
                    long due=t0+(long)((elapsed-first)*1000000D/speed);
                    pace(due);
                    if(System.nanoTime()-due>10000000)late++;
                }
                if(sizes&&key.equals("s1"))bases.add(v);
                Sample res;
                if(sizes&&key.equals("delta")){
                    String base=bases.get(adds);
                    Sample saved=send(pub,base,"put",null,base);
                    groups.computeIfAbsent("base",x->new ArrayList<>()).add(saved.bytes);
                    res=send(pub,v,"add",saved.u,base+v);adds++;
                    Sample gone=send(pub,null,"delete",null,null);del++;
                    groups.computeIfAbsent("delete",x->new ArrayList<>()).add(gone.bytes);
                }else res=send(pub,v,"put",null,v);
                groups.computeIfAbsent(key,x->new ArrayList<>()).add(res.bytes);
                observed.add(res.micros);total+=v.length(); n++;
                report("sample","i",n,"pub",pub,"kind",key,"valueB",v.length(),"wireB",res.bytes,"checkedUs",res.micros,"whenMs",(System.nanoTime()-t0)/1000000);
            }
        }
        quiesce();
        check(!observed.isEmpty(),"no samples");
        observed.sort(null);
        for(var e:groups.entrySet()){
            List<Long> a=e.getValue();
            report("group","kind",e.getKey(),"n",a.size(),"bytes",a.stream().mapToLong(Long::longValue).sum(),"min",Collections.min(a),"max",Collections.max(a));
        }
        long all=n+adds+del;
        report("replay","rows",n,"totalWrites",all,"uniqueChecked",unique.size(),"subChecked",unique.size(),"rawVerified",rawVerified,"visibilityMiss",visibilityMiss,"nonIncreasing",nonIncreasing,"skippedPrepare",skipped,"inputB",total,"peerBytes",get("wire"),"sync",get("sync12")+get("sync23"),"ack",get("ack21"),"self",get("selfAck"),"speed",speed,"clockGuard",guarded,"guardWaits",waits,"lateBy10ms",late,"p50us",pct(.50),"p95us",pct(.95),"wallMs",(System.nanoTime()-t0)/1000000);
        check(unique.size()==all && get("sync12")==all && get("sync23")==all && get("ack21")==all && get("selfAck")==0,"packet counts");
    }
    public static void main(String[] args){run(()->new Replay().test(args));}
}
