package validation;

import java.util.*;
import ripple.common.entity.*;
import ripple.server.RippleServer;
import ripple.client.RippleClient;
import io.netty.channel.*;

/* Re-run the sequence in ripple-test/.../platform/TestGuaranteeConsistency
   (24b5a34) using today's explicit address overloads. Replace keyboard waits by
   observable barriers, validate storage (not just the return from put). */
public class Consistency extends Lab {
    static final int N=10,C=30;
    static final String KEY="test";
    final List<RippleServer> servers=new ArrayList<>();
    final List<RippleClient> clients=new ArrayList<>();
    int ready(){
        int n=0;
        for(RippleServer srv:servers)for(NodeMetadata p:peers)
            if(Boolean.TRUE.equals(srv.getNode().getHealthManager().getAliveMap().get(p)))n++;
        return n;
    }
    int subs(){
        int n=0;
        for(RippleServer srv:servers){
            var set=srv.getNode().getSubscription().get(new Item(APP,KEY));
            if(set!=null)n+=set.size();
        }
        return n;
    }
    int countServer(UUID u){
        int n=0;
        for(RippleServer srv:servers)if(srv.getNode().getStorage().getMessageService().exist(u))n++;
        return n;
    }
    int countClient(UUID u){
        int n=0;for(RippleClient c:clients)if(c.getStorage().getMessageService().exist(u))n++;
        return n;
    }
    int countAck(UUID u){
        return servers.get(0).getNode().getStorage().getAckService().getAck(u).getAckNodes().size();
    }
    int countOnline(){
        int n=0;
        for(int i=0;i<N-1;i++)if(servers.get(i).getNode().getApiServer().findChannel(HOST,peers.get(N-1).getPort())!=null)n++;
        return n;
    }
    UUID put(String v){
        var source=servers.get(0).getNode();
        check(source.put(APP,KEY,v),"put");
        return source.getStorage().getMessageService().findMessages(APP,KEY).stream()
            .filter(m->m instanceof UpdateMessage u && v.equals(u.getValue())).findFirst().orElseThrow().getUuid();
    }
    void phase(String stage,UUID u,String value,int target,int secs)throws Exception{
        long t=System.nanoTime();
        do {
            Thread.sleep(100);
            if(countServer(u)>=target && countAck(u)>=target && countClient(u)==C)break;
        }while((System.nanoTime()-t)<secs*1000000000L);
        int good=0,goodClient=0;
        for(RippleServer srv:servers)if(srv.getNode().getStorage().getMessageService().exist(u)&&value.equals(srv.getNode().getWithValue(APP,KEY).getValue()))good++;
        for(RippleClient c:clients)if(c.getStorage().getMessageService().exist(u)&&value.equals(c.getWithValue(APP,KEY).getValue()))goodClient++;
        report(stage,"db",countServer(u),"serverValues",good,"ack",countAck(u),"clientDB",countClient(u),"clientValues",goodClient,"node10Inbound",countOnline(),"waitMs",(System.nanoTime()-t)/1000000);
    }
    void mapping(String stage){
        for(var srv:servers){
            var set=srv.getNode().getSubscription().get(new Item(APP,KEY));
            if(set==null||set.isEmpty())continue;
            var sorted=new ArrayList<>(set);
            Collections.sort(sorted);
            int available=0;String pattern="";
            for(var meta:sorted){
                boolean ok=false;
                if(srv.getNode().isRunning()){
                    var snapshot=new ArrayList<>(srv.getNode().getApiServer().getConnectedNodes());
                    for(Channel c:snapshot) if(c!=null&&c.isActive()&&c.remoteAddress() instanceof java.net.InetSocketAddress ep
                        && ep.getPort()==meta.getPort()&&ep.getHostString().equals(meta.getAddress()))ok=true;
                }
                if(ok)available++;
                pattern+=ok?"1":"0";
            }
            report("callbacks","stage",stage,"owner",srv.getId(),"registered",set.size(),"available",available,"links",pattern);
        }
    }
    void test(boolean isolate)throws Exception{
        guard();
        for(int i=1;i<=N;i++){
            RippleServer s=RippleServer.treeProtocol(i,"srv"+i+".db",HOST,0,0,2);
            check(s.start(),"start server "+i); servers.add(s);
            peers.add(new NodeMetadata(i,HOST,s.getApiPort()));
        }
        for(RippleServer s:servers)s.initCluster(peers);
        until(()->ready()==N*N,"heartbeats "+ready(),30000);
        // Same guard as the three-node case, drop only self-directed ACKs.
        for(RippleServer s:servers){
            var chans=new ArrayList<>(s.getNode().getApiServer().getConnectedNodes());
            for(Channel ch:chans)if(((java.net.InetSocketAddress)ch.remoteAddress()).getPort()==s.getApiPort())install(ch,s.getId(),s.getId());
        }
        for(int i=1;i<=C;i++){
            RippleClient c=new RippleClient(peers,"cli"+i+".db",HOST){
                @Override public void systemInfo(int id) {if(!isolate)super.systemInfo(id);}
            };
            check(c.start(),"start client "+i);clients.add(c);
            // Keep subscription, callback, storage and routing intact. Optional CPU polling is bypassed above.
        }
        for(RippleClient c:clients)c.subscribe(APP,KEY);
        until(()->subs()==C,"subscriptions",8000);
        until(()->clients.stream().allMatch(c->servers.stream().anyMatch(s->s.getNode().getApiServer().findChannel(HOST,c.getApiPort())!=null)),"callbacks",8000);
        report("scenario","servers",servers.size(),"branch",2,"clients",clients.size(),"subscriptions",subs(),"heartbeat",ready());
        report("clientPoll","enabled",!isolate);
        mapping("initial");UUID v1=put("test");
        phase("initial",v1,"test",10,12);
        var ten=servers.get(N-1);
        check(ten.stop(),"stop node 10");
        until(()->countOnline()==0,"disconnect node 10",5000);
        mapping("offline");UUID v2=put("newTest");
        phase("offline",v2,"newTest",9,9);
        check(!ten.getNode().getStorage().getMessageService().exist(v2),"offline node changed");
        check(ten.start(),"restart node 10");
        check(ten.getApiPort()==peers.get(N-1).getPort(),"stable api port");
        phase("restart",v2,"newTest",10,30);
        mapping("restart");
        var missing=new ArrayList<RippleClient>();
        Map<Integer,Integer> byNode=new TreeMap<>();
        for(RippleClient c:clients)if(!c.getStorage().getMessageService().exist(v2)){
            missing.add(c);
            int id=c.getSubscriptions().get(new Item(APP,KEY)).getId();
            byNode.merge(id,1,Integer::sum);
        }
        report("missing","total",missing.size(),"owners",byNode.toString());
        // Optional diagnostic after the original scenario, without changing production code.
        for(RippleClient c:missing){
            Channel link=c.findOrConnectToServer(APP,KEY);
            until(()->link.isActive()&&link.localAddress()!=null&&link.remoteAddress()!=null,"client link",4000);
            c.fullyGet(APP,KEY);
        }
        phase("explicitGet",v2,"newTest",10,5);
        for(RippleClient c:missing)c.subscribe(APP,KEY);
        Thread.sleep(900);mapping("resubscribe");
        UUID v3=put("thirdTest");
        phase("nextWrite",v3,"thirdTest",10,8);
        report("loopGuard","self",get("selfAck"));
    }
    public static void main(String[] args){run(()->new Consistency().test(args.length==0||!args[0].equals("native")));}
}
