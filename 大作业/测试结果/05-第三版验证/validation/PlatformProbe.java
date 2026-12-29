package validation;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;
import ripple.client.RippleClient;
import ripple.common.entity.*;
import ripple.server.RippleServer;
import io.netty.channel.Channel;


/** Observations added to temporary copies of the authors' console programs. */
public final class PlatformProbe extends Lab {
    static final Item ITEM=new Item(APP,"test");
    static final PlatformProbe probe=new PlatformProbe();
    static int source=1;
    static List<RippleServer> servers;
    static List<RippleClient> clients=List.of();
    static long lastStamp=-1;
    static int lastSubscriptions;
    static int stage;
    static String program;
    static int subscriptions(){
        int count=0;
        for(var server:servers) {
            var n=server.getNode();
            synchronized(n) {
                var set=n.getSubscription().get(ITEM);
                count+=set==null?0:set.size();
            }
        }
        return count;
    }
    public static void begin(String s)throws Exception{
        guard();program=s;
        report("program","class",s);
    }
    public static void cluster(List<RippleServer> src,List<NodeMetadata> peers)throws Exception{
        servers=src;
        int n=src.size();
        until(()->src.stream().allMatch(s->peers.stream().allMatch(p->Boolean.TRUE.equals(
                s.getNode().getHealthManager().getAliveMap().get(p)))),"cluster heartbeats",28000);
        int links=0;
        for(var server:servers){
            for(var peer:peers){
                Channel c=server.getNode().getApiServer().findChannel(HOST,peer.getPort());
                check(c!=null&&c.isActive(),"peer channel");
                probe.install(c,server.getId(),peer.getId());links++;
            }
        }
        report("cluster","servers",n,"heartbeat",n*n,"links",links);
    }
    public static void running(List<RippleClient> list){
        clients=list;
        long alive=clients.stream().filter(c->c.isRunning()&&c.getServerChannel().isActive()).count();
        report("running","clients",clients.size(),"active",alive);
        check(alive==clients.size(),"client bind");
    }
    public static void subscribed()throws Exception{
        int n=clients.size();
        until(()->subscriptions()==n && clients.stream().allMatch(c->{
            var owner=c.getSubscriptions().get(ITEM);
            if(owner==null)return false;
            var ch=servers.get(owner.getId()-1).getNode().getApiServer().findChannel(HOST,c.getApiPort());
            return ch!=null&&ch.isActive();
        }),"all callbacks active",8500);
        report("subscribed","registered",subscriptions(),"expected",n);
    }
    public static void unsubscribed()throws Exception{
        int atReturn=subscriptions();
        until(()->subscriptions()==0&&clients.stream().noneMatch(c->c.getSubscriptions().containsKey(ITEM)),"unsubscribe completed",6500);
        report("unsubscribed","stillPresentAtLoopExit",atReturn,"registered",subscriptions());
    }
    static AbstractMessage find(String value){
        for(var m:servers.get(0).getNode().getStorage().getMessageService().findMessages(APP,"test")){
            if(m instanceof UpdateMessage u && value.equals(u.getValue()))return m;
        }
        return null;
    }
    public static void beforeImmediateUnsubscribe() {
        lastSubscriptions=-1; // no sampling between the loop and the next write
        probe.metrics.clear();
    }
    public static void pre()throws Exception {
        if(lastStamp>=0)until(()->System.currentTimeMillis()>lastStamp,"wall clock catch-up",5000);
        lastSubscriptions=subscriptions();
        probe.metrics.clear();
    }
    static long sum(String prefix){
        return probe.metrics.entrySet().stream().filter(e->e.getKey().startsWith(prefix)).mapToLong(e->e.getValue().sum()).sum();
    }
    public static void value(String val,boolean push)throws Exception{
        boolean already=find(val)!=null;
        var found=new AtomicReference<AbstractMessage>();
        until(()->{found.set(find(val));return found.get()!=null;},"delivery to node 1",7500);
        var message=found.get();
        var uuid=message.getUuid();
        source=message.getLastUpdateServerId();
        var db=servers.get(source-1).getNode().getStorage();
        lastStamp=message.getLastUpdate().getTime();
        int n=servers.size();
        until(()->{
            var a=db.getAckService().getAck(uuid);
            return a!=null && a.getAckNodes().size()==n &&
                servers.stream().allMatch(s->s.getNode().getStorage().getMessageService().exist(uuid)) &&
                (!push||clients.stream().allMatch(c->c.getStorage().getMessageService().exist(uuid)));
        },"replicas, confirmations and callback rows",11000);
        if(!push)Thread.sleep(1500);
        int rawS=0,goodS=0,rawC=0,goodC=0;
        for(var s:servers){
            var node=s.getNode();
            if(node.getStorage().getMessageService().exist(uuid))rawS++;
            if(val.equals(node.getWithValue(APP,"test").getValue()))goodS++;
        }
        for(var c:clients){
            if(c.getStorage().getMessageService().exist(uuid))rawC++;
            if(val.equals(c.getWithValue(APP,"test").getValue()))goodC++;
        }
        var a=db.getAckService().getAck(uuid);
        report("delivery","stage",++stage,"value",val,"subscribers",lastSubscriptions,"origin",source,
               "node1ImmediatelyVisible",already,"servers",rawS,"serverValues",goodS,
               "ack",a.getAckNodes().size(),"clientRows",rawC,"clientValues",goodC,
               "syncOut",sum("sync"),"ackOut",sum("ack"),"self",probe.get("selfAck"),"checkMs",push?0:1500);
        boolean allowed=(lastSubscriptions<0&&!push)||rawC==(push?clients.size():0);
        check(rawS==n && goodS==n && a.getAckNodes().size()==n && allowed && goodC==rawC,"replica mismatch");
        if(lastSubscriptions<0) {
            report("afterImmediate","registered",subscriptions(),"newValueReceived",rawC,"windowMs",1500);
            check(subscriptions()==0,"unsubscribe eventually completed");
        }
        check(probe.get("selfAck")==0,"self ACK");
    }
    public static int origin(){return source-1;}
    public static void finish(){
        report("done","ok",true);System.exit(0);
    }
}
