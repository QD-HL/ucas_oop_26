package validation;

import java.nio.file.*;
import java.util.*;
import ripple.common.entity.*;

/* Same base UUID across 20 ADD_ENTRY updates, as in the commented example in
   historical TestRipple. Compare sending a fresh full value after each two deltas.
   The resolver is LWW, so the oracle is base plus the latest delta, never a sum. */
public class Delta extends Replay {
    void testDelta(String filename)throws Exception{
        start(1);openClients();
        var data=Files.readAllLines(Path.of(filename));
        String base=data.get(1).split("\t",4)[3];
        var parts=data.stream().filter(x->x.contains("\tdelta\t")).map(x->x.split("\t",4)[3]).limit(20).toList();
        check(base.length()==1024&&parts.size()==20,"input");
        long beforeTS=-1;
        for(boolean rebase:new boolean[]{false,true}){
            UUID root=null;
            int ok=0,gone=0,raw=0;
            for(int j=0;j<20;j++){
                if(j==0||rebase&&j%2==0){
                    long prev=beforeTS;
                    until(()->System.currentTimeMillis()>prev,"clock",4000);
                    root=send(0,base,"put",null,base).u();
                    beforeTS=nodes[1].getStorage().getMessageService().getMessageByUuid(root).getLastUpdate().getTime();
                }
                long prev=beforeTS;
                until(()->System.currentTimeMillis()>prev,"clock",4000);
                String delta=parts.get(j);
                last=null;long r=get("rxAckReply"),s=get("rxSUCCESS");
                writers[j%3].incrementalUpdate(APP,"test",root,Constants.ATOMIC_OPERATION_ADD_ENTRY,delta);
                until(()->last!=null&&get("rxAckReply")>r&&get("rxSUCCESS")>=s+2,"delta",4000);
                UUID u=last;
                until(()->reader.getStorage().getMessageService().exist(u),"subscriber",4000);
                check(complete(u)&&replicated(u),"ACK");
                for(int i=1;i<=3;i++)raw(nodes[i].getStorage().getMessageService().getMessageByUuid(u),"add",delta,root);
                raw(reader.getStorage().getMessageService().getMessageByUuid(u),"add",delta,root);raw++;
                beforeTS=nodes[1].getStorage().getMessageService().getMessageByUuid(u).getLastUpdate().getTime();
                check(beforeTS>prev,"clock moved during write");
                boolean hadRoot=exists(1,root);
                String current=read(1,"test");
                check(Objects.equals(current,read(2,"test"))&&Objects.equals(current,read(3,"test"))&&Objects.equals(current,reader.getWithValue(APP,"test").getValue()),"replicas diverged");
                boolean hasRoot=exists(1,root);
                if((base+delta).equals(current))ok++;
                if(!hasRoot)gone++;
                report("delta","refresh",rebase,"i",j+1,"baseBeforeRead",hadRoot,"baseAfterRead",hasRoot,"bytes",current==null?"null":current.length(),"valueMatches",(base+delta).equals(current));
            }
            report("deltaCase","refresh",rebase,"applied",raw,"valueMatches",ok,"baseMissing",gone);
        }
    }
    public static void main(String[] argv){run(()->new Delta().testDelta(argv[0]));}
}
