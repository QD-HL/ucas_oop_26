package validation;
import io.netty.channel.ChannelHandlerContext;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import ripple.common.entity.Ack;
import ripple.common.tcp.message.SyncRequest;

/* Recreate a precise amount of missing confirmation metadata in a disposable
   copy of the fully verified three-replica snapshot. No receiver row is deleted. */
public class Selective extends Prefill {
    final Set<UUID> atReceiver=ConcurrentHashMap.newKeySet();
    @Override boolean intercept(int here,int other,ChannelHandlerContext ctx,Object msg){
        if(here==3 && other==1 && msg instanceof SyncRequest s) {
            check(atReceiver.add(s.getMessageUuid()),"duplicate request in same round");
        }
        return false;
    }
    @Override void sample(int n)throws Exception {
        var service=nodes[1].getStorage().getAckService();
        List<UUID> ids=service.getAllAcks().stream().map(Ack::getMessageUuid).sorted().toList();
        check(ids.size()==n && n==1000,"snapshot");
        int offset=0;
        for(int missing:new int[]{0,1,10,100,0}){
            quiesce();
            var req=new HashSet<>(ids.subList(offset,offset+missing));offset+=missing;
            for(UUID uuid:req){
                check(complete(uuid)&&replicated(uuid),"precondition");
                check(service.removeAck(uuid),"remove old ACK");
                check(service.initAck(uuid,List.of(1,2,3)),"rebuild ACK");
                check(service.recordAck(uuid,1)&&service.recordAck(uuid,2),"A + B");
                check(!acked(uuid,3)&&exists(3,uuid),"C data present, ACK absent");
            }
            var before=service.getAllAcks();
            check(before.size()==n && before.stream().filter(a->!a.getAckNodes().contains(3)).count()==missing,"amount missing");
            long sent=get("sync13"),other=get("sync12"),replies=get("rxDUPLICATED"),wire=get("wire");
            reads.set(0);closes.set(0);atReceiver.clear();
            measuring=Thread.currentThread();
            try{nodes[1].getTracker().retry();}finally{measuring=null;}
            until(()->get("rxDUPLICATED")-replies>=missing,"duplicate reply",6500);
            until(()->req.stream().allMatch(this::complete),"confirmation repaired",6500);
            quiesce();
            var after=service.getAllAcks();
            long ok=after.stream().filter(a->a.getAckNodes().containsAll(List.of(1,2,3))).count();
            report("selective","records",n,"missing",missing,"messageReads",reads.get(),"closedQueries",closes.get(),
                "aToC",get("sync13")-sent,"aToB",get("sync12")-other,"duplicates",get("rxDUPLICATED")-replies,
                "exactSet",atReceiver.equals(req),"peerBytes",get("wire")-wire,"complete",ok);
            check(after.size()==n && ok==n && reads.get()==missing && closes.get()==missing,"counts");
            check(atReceiver.equals(req) && get("sync13")-sent==missing && get("sync12")==other,"wrong target");
            check(get("rxDUPLICATED")-replies==missing && get("selfAck")==0,"response counts");
        }
    }
    public static void main(String[] args){run(()->new Selective().test(args));}
}
