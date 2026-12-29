package validation;
import io.netty.channel.*;
import java.util.*;
import java.util.concurrent.atomic.*;
import ripple.common.tcp.message.SyncRequest;
/* Native Worker, reconnect and timeout. No manual retry, no fake clock. */
public class Auto extends Lab {
    volatile String key;
    final AtomicBoolean cut=new AtomicBoolean();
    @Override boolean intercept(int here,int other,ChannelHandlerContext ctx,Object msg){
        if(here==3&&msg instanceof SyncRequest s&&s.getKey().equals(key)&&cut.compareAndSet(true,false)){
            count("interrupt");ctx.close();return true;
        }
        return false;
    }
    void test(int branch,int reps)throws Exception{
        start(branch);int a=branch==1?2:1;
        for(int i=1;i<=3;i++){
            Thread t=new Thread(nodes[i].getWorker(),"native-worker-"+i);
            t.setDaemon(true);t.start();
        }
        Thread.sleep(1400);
        for(int i=1;i<=reps;i++){
            key="auto"+i;cut.set(true);
            long origin=System.nanoTime(); UUID u=submit(key,"trial"+i);
            until(()->!cut.get()&&outbound(a,3)==null&&acked(u,2),"connection closed",2500);
            Thread.sleep(150);check(!exists(3,u),"no receiver row");
            boolean before=acked(u,3);
            long recovered=-1,reconnected=-1;
            long window=branch==1?13600:24600;
            do{
                long ms=(System.nanoTime()-origin)/1000000;
                if(outbound(a,3)!=null&&reconnected<0){reconnected=ms;install(outbound(a,3),a,3);if(reverse(a,3)!=null)install(reverse(a,3),3,a);}
                if(recovered<0&&exists(3,u)&&complete(u)) recovered=ms;
                Thread.sleep(50);
            }while((System.nanoTime()-origin)/1000000<window);
            check(reconnected>=0,"native reconnect");
            boolean same=exists(3,u)&&("trial"+i).equals(read(3,key));
            report("auto","trial",i,"branch",branch,"cAckBefore",before,"cBefore",false,"reconnectedMs",reconnected,"recoveredMs",recovered,"windowMs",window,"valueCorrect",same,"cAckAfter",acked(u,3));
            if(i<reps)Thread.sleep(500);
        }
    }
    public static void main(String[] args){run(()->new Auto().test(Integer.parseInt(args[0]),Integer.parseInt(args[1])));}
}
