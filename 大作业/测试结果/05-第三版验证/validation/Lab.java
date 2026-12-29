package validation;

import io.netty.buffer.ByteBuf;
import io.netty.channel.*;
import java.net.InetSocketAddress;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.*;
import ripple.common.entity.*;
import ripple.common.tcp.message.*;
import ripple.server.core.*;
import ripple.server.core.overlay.tree.TreeOverlay;
import ripple.server.tcp.*;
import ripple.server.tcp.message.AckRequest;
import ripple.server.tcp.message.AckResponse;

/* Same harness for each build. Real Netty sockets in a private loopback namespace. */
class Lab {
    static final String HOST="127.0.0.1", APP="testApp";
    static final int PORT=4100;
    static void check(boolean ok, String what){ if(!ok)throw new AssertionError(what); }
    static void until(BooleanSupplier ok,String what,int ms) throws Exception {
        long end=System.nanoTime()+ms*1000000L;
        do {if(ok.getAsBoolean())return; Thread.sleep(2);}while(System.nanoTime()<end);
        check(ok.getAsBoolean(),"timeout: "+what);
    }
    static void report(String tag,Object...fields){
        StringBuilder line=new StringBuilder("MEASURE\t"+tag);
        for(int i=0;i<fields.length;i+=2)line.append("\t").append(fields[i]).append("=").append(fields[i+1]);
        System.out.println(line); System.out.flush();
    }
    static void guard()throws Exception{
        check("private-lo".equals(System.getenv("RIPPLE_LAB")),"use run.py");
        var links=Collections.list(java.net.NetworkInterface.getNetworkInterfaces());
        check(links.size()==1 && links.get(0).isLoopback() && links.get(0).isUp(),"loopback only");
        check(Files.readAllLines(Path.of("/proc/self/net/route")).size()==1,"private routing table");
        report("network","interfaces",links.get(0).getName(),"externalRoutes",0);
    }
    final Node[] nodes=new Node[4];
    final List<NodeMetadata> peers=new ArrayList<>();
    final Map<String,LongAdder> metrics=new ConcurrentHashMap<>();
    long get(String k){LongAdder a=metrics.get(k);return a==null?0:a.sum();}
    void add(String k,long n){metrics.computeIfAbsent(k,i->new LongAdder()).add(n);}
    void count(String k){add(k,1);}
    Channel outbound(int a,int b){return nodes[a].getApiServer().findChannel(HOST,PORT+b);}
    Channel reverse(int a,int b){
        Channel from=outbound(a,b);
        if(from==null)return null;
        for(Channel c:new ArrayList<>(nodes[b].getApiServer().getConnectedNodes())){
            if(c.isActive()&&from.localAddress().equals(c.remoteAddress())&&from.remoteAddress().equals(c.localAddress()))return c;
        }
        return null;
    }
    // Pipeline head sees serialized frames, including the length prefix, in either direction.
    // Inbound request observation runs between MessageDecoder and ServerMessageHandler.
    void install(Channel c,int a,int b)throws Exception{
        c.eventLoop().submit(()->{
            if(c.pipeline().get("lab-wire")!=null)return;
            c.pipeline().addFirst("lab-wire",new ChannelOutboundHandlerAdapter(){
                @Override public void write(ChannelHandlerContext x,Object obj,ChannelPromise p)throws Exception{
                    if(obj instanceof ByteBuf buf){
                        add("wire",buf.readableBytes());
                        add("wire"+a+b,buf.readableBytes());
                    }
                    x.write(obj,p);
                }
            });
            String handler=c.pipeline().context(ServerMessageHandler.class).name();
            c.pipeline().addBefore(handler,"lab-events",new ChannelDuplexHandler(){
                @Override public void write(ChannelHandlerContext x,Object obj,ChannelPromise p)throws Exception{
                    if(a==b && obj instanceof AckRequest){
                        // Stop at the first attempt. Never feed a self-directed ACK back to its source.
                        count("selfAck"); p.trySuccess(); return;
                    }
                    if(obj instanceof SyncRequest)count("sync"+a+b);
                    if(obj instanceof AckRequest)count("ack"+a+b);
                    if(obj instanceof SyncResponse sr)count("sent"+sr.getResult().name());
                    x.write(obj,p);
                }
                @Override public void channelRead(ChannelHandlerContext x,Object obj)throws Exception{
                    if(obj instanceof SyncRequest)count("rxSync"+b+a);
                    if(obj instanceof SyncResponse sr)count("rx"+sr.getResult().name());
                    if(obj instanceof AckRequest)count("rxAck");
                    if(obj instanceof AckResponse)count("rxAckReply");
                    if(!intercept(a,b,x,obj))x.fireChannelRead(obj);
                }
            });
        }).sync();
    }
    boolean intercept(int here,int other,ChannelHandlerContext ctx,Object msg){return false;}
    void connect(int a,int b) throws Exception {
        nodes[a].getApiServer().connect(HOST,PORT+b);
        until(()->outbound(a,b)!=null&&reverse(a,b)!=null,"connect "+a+"->"+b,4000);
        install(outbound(a,b),a,b);install(reverse(a,b),b,a);
    }
    Node makeNode(int i,int branch){return new Node(i,new TreeOverlay(branch),"n"+i+".db",HOST,PORT+i,0);}
    void start(int branch)throws Exception{
        guard();
        for(int i=1;i<=3;i++)peers.add(new NodeMetadata(i,HOST,PORT+i));
        for(int i=1;i<=3;i++){
            Node n=nodes[i]=makeNode(i,branch);
            n.setNodeList(peers);n.getHealthManager().init();n.getOverlay().buildOverlay(peers);
            n.setApiServer(new NettyServer(n,HOST,PORT+i));check(n.getApiServer().start(),"bind");
            n.setRunning(true);
        }
        for(int a=1;a<=3;a++)for(int b=1;b<=3;b++)connect(a,b);
        for(int a=1;a<=3;a++){
            nodes[a].getHealthManager().checkHealth();
            int id=a;
            until(()->peers.stream().allMatch(m->nodes[id].getHealthManager().isAlive(m)),"heartbeat "+a,3000);
        }
        report("cluster","branch",branch,"channels",9,"health","3x3","storage","sqlite");
        metrics.clear();
    }
    UUID submit(String key,String val)throws Exception{
        UpdateMessage m=new UpdateMessage(APP,key,val,new Date(),1); m.setFromId(1);
        check(nodes[1].propagateMessage(m)==Result.SUCCESS,"put "+key);
        return m.getUuid();
    }
    boolean exists(int id, UUID u){return nodes[id].getStorage().getMessageService().exist(u);}
    boolean acked(UUID u,int id){
        var ack=nodes[1].getStorage().getAckService().getAck(u);
        return ack!=null&&ack.getAckNodes().contains(id);
    }
    boolean complete(UUID u){var ack=nodes[1].getStorage().getAckService().getAck(u);return ack!=null&&ack.getAckNodes().containsAll(List.of(1,2,3));}
    boolean replicated(UUID u){return exists(1,u)&&exists(2,u)&&exists(3,u);}
    String read(int i,String key){var t=nodes[i].getWithValue(APP,key); return t==null?null:t.getValue();}
    void quiesce() throws Exception {
        for(int n=1;n<=3;n++)for(Channel c:new ArrayList<>(nodes[n].getApiServer().getConnectedNodes()))c.eventLoop().submit(()->{}).sync();
    }
    static void run(Throwing fn){
        try{fn.go();report("done","ok",true);System.exit(0);}
        catch(Throwable t){t.printStackTrace(); System.exit(1);}
    }
    interface Throwing{void go()throws Exception;}
}
