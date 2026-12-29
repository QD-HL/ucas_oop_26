package validation;
import io.netty.channel.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import ripple.common.tcp.message.*;
import ripple.server.tcp.message.AckRequest;
public class Faults extends Lab {
    final AtomicBoolean cut=new AtomicBoolean(),lost=new AtomicBoolean();
    volatile UUID delay;
    volatile Runnable release;
    @Override boolean intercept(int here,int other,ChannelHandlerContext ctx,Object msg) {
        if(here==3 && msg instanceof SyncRequest s && s.getKey().startsWith("cut") && cut.compareAndSet(true,false)) {
            count("cut");ctx.close();return true; // genuine TCP data, disconnected before business handler
        }
        if(here==1 && other==3 && msg instanceof SyncResponse sr && lost.compareAndSet(true,false)){
            count("lost");return true; // reply decoded but never passed to handler
        }
        if(here==1 && msg instanceof AckRequest a && a.getMessageUuid().equals(delay)){
            delay=null;release=()->ctx.executor().execute(()->ctx.fireChannelRead(msg));
            return true;
        }
        return false;
    }
    void late(int r)throws Exception{
        String k="late"+r;
        long prior=get("selfAck"),answers=get("rxAckReply");
        var m=new ripple.common.entity.UpdateMessage(APP,k,"one",new Date(),1);m.setFromId(1);
        delay=m.getUuid();release=null;
        check(nodes[1].propagateMessage(m)==Result.SUCCESS,"late");
        until(()->release!=null&&replicated(m.getUuid())&&acked(m.getUuid(),2),"hold forwarded ACK",4000);
        check(!acked(m.getUuid(),3),"cannot be pre-confirmed");
        for(int j=2;j<=4;j++){
            Thread.sleep(12);
            UUID u=submit(k,"v"+j);
            until(()->complete(u)&&replicated(u),"later version "+j,4000);
        }
        until(()->get("rxAckReply")>=answers+3,"3 other ACKs",2000);
        check(exists(1,m.getUuid()),"first version before read");
        check("v4".equals(read(1,k)),"current value");
        check(!exists(1,m.getUuid())&&nodes[1].getStorage().getAckService().getAck(m.getUuid())==null,"SQLite retention");
        release.run();
        until(()->get("rxAckReply")>=answers+4,"late ack replied",3000);
        quiesce();
        report("late","trial",r,"removed",true,"selfAttempts",get("selfAck")-prior,"ackReplies",get("rxAckReply")-answers,"latest","v4");
    }
    void relay(int r)throws Exception{
        String k="cutRelay"+r;cut.set(true);
        long a=get("cut"),b=get("sync13");
        UUID u=submit(k,"v");
        until(()->get("cut")==a+1&&exists(2,u)&&acked(u,2)&&outbound(2,3)==null,"relay cut",5000);
        Thread.sleep(120);quiesce();
        boolean pre=acked(u,3);
        check(!exists(3,u),"not applied on third server");
        connect(2,3);
        nodes[1].getTracker().retry();
        if(!pre)until(()->replicated(u)&&complete(u),"relay repaired",5000);
        Thread.sleep(80);quiesce();
        report("relayCut","trial",r,"cBefore",false,"cAckBefore",pre,"directResends",get("sync13")-b,"cAfter",exists(3,u),"cAckAfter",acked(u,3));
    }
    void direct()throws Exception{
        cut.set(true);UUID u=submit("cutDirect","direct");
        until(()->!cut.get() && outbound(1,3)==null && acked(u,2),"direct cut",5000);
        Thread.sleep(100);quiesce();
        boolean pre=acked(u,3);check(!exists(3,u),"c missed direct");
        connect(1,3);
        lost.set(true);UUID v=submit("dropResponse","response");
        until(()->!lost.get()&&replicated(v)&&acked(v,2),"response lost",5000);
        Thread.sleep(100);quiesce();boolean preLost=acked(v,3);
        long start=get("sync13"), dup=get("rxDUPLICATED");
        nodes[1].getTracker().retry();
        Thread.sleep(100);long early=get("sync13")-start;
        Thread.sleep(10300);
        nodes[1].getTracker().retry();
        if(!pre)until(()->replicated(u)&&complete(u),"direct repair",4000);
        if(!preLost)until(()->complete(v),"reply repair",4000);
        Thread.sleep(150);quiesce();
        int n=nodes[3].getStorage().getMessageService().findMessages(APP,"dropResponse").size();
        report("directCut","cBefore",false,"cAckBefore",pre,"cAfter",exists(3,u),"cAckAfter",acked(u,3));
        report("lostReply","cBefore",true,"cAckBefore",preLost,"cAfter",exists(3,v),"cAckAfter",acked(v,3),"duplicateReplies",get("rxDUPLICATED")-dup,"storedRows",n);
        report("retryPair","earlySync",early,"afterExpirySync",get("sync13")-start-early);
    }
    void test(int branch,int reps)throws Exception{
        start(branch);
        UUID u=submit("healthy","v");
        until(()->replicated(u)&&complete(u),"basic replication",4000);
        if(branch==1)until(()->get("rxAckReply")==1,"basic ACK",2500);
        quiesce();
        report("control","stored",3,"acked",3,"wire",get("wire"),"self",get("selfAck"),"aToB",get("sync12"),"bToC",get("sync23"),"aToC",get("sync13"));
        if(branch==1){
            for(int i=1;i<=reps;i++)late(i);
            for(int i=1;i<=reps;i++)relay(i);
        }else direct();
    }
    public static void main(String[] args){
        run(()->new Faults().test(Integer.parseInt(args[0]),Integer.parseInt(args[1])));
    }
}
