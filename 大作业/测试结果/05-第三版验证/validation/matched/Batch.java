package validation;

import java.util.*;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import ripple.common.entity.UpdateMessage;
import ripple.common.tcp.message.Result;

/** Compare a bounded, identical batch. Count serialized bytes and wait for actual replies. */
public final class Batch extends Lab {
    static final int N = 8;
    static final String[] profiles = {"short4","json1","json8","text8"};
    static String value(String profile,int seq) {
        if (profile.equals("short4")) return String.format(Locale.ROOT,"%04d",seq);
        if (profile.equals("text8")) {
            String chars="abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789+/";
            Random prng=new Random(718207L+seq);
            StringBuilder b=new StringBuilder();
            for(int i=0;i<8223;i++) b.append(chars.charAt(prng.nextInt(64)));
            return b.toString();
        }
        int target = profile.equals("json1")?1024:8192;
        StringBuilder b=new StringBuilder("{\"services\":[");
        for(int i=0;b.length()<target-2;i++){
            if(i>0)b.append(',');
            b.append("{\"id\":").append(i).append(",\"host\":\"10.0.0.").append(i%250+1)
             .append("\",\"port\":3001,\"ok\":true}");
        }
        return b.append("]}").toString();
    }
    void batch(String name,int rep)throws Exception{
        List<UpdateMessage> events=new ArrayList<>();
        MessageDigest h=MessageDigest.getInstance("SHA-256");
        for(int i=0;i<N;i++){
            int seq=rep*100+i;
            String key=String.format(Locale.ROOT,"k%02d%02d%02d",Arrays.asList(profiles).indexOf(name),rep,i);
            String val=value(name,seq);
            UUID id=UUID.nameUUIDFromBytes(key.getBytes(StandardCharsets.US_ASCII));
            UpdateMessage m=new UpdateMessage(id,APP,key,val,new Date(1798200000000L+seq),1);
            m.setFromId(1);events.add(m);
            h.update((key+"\t"+id+"\t"+val+"\n").getBytes(StandardCharsets.US_ASCII));
        }
        quiesce();metrics.clear();
        long t0=System.nanoTime();
        for(UpdateMessage m:events)check(nodes[1].propagateMessage(m)==Result.SUCCESS,"source write");
        until(()->get("rxSUCCESS")==N*2,"16 sync responses",9000);
        long end=System.nanoTime();
        quiesce();
        int verified=0;
        for(UpdateMessage m:events){
            for(int j=1;j<=3;j++){
                var got=nodes[j].getStorage().getMessageService().getMessageByUuid(m.getUuid());
                check(got instanceof UpdateMessage r && r.getUuid().equals(m.getUuid()) &&
                    r.getKey().equals(m.getKey()) && r.getApplicationName().equals(APP) &&
                    r.getValue().equals(m.getValue()) && r.getLastUpdate().equals(m.getLastUpdate()),"content mismatch");
                verified++;
            }
            until(()->complete(m.getUuid()),"ACK list",2000);
        }
        long verifiedAt=System.nanoTime();
        check(get("sync12")==N && get("sync13")==N && get("selfAck")==0 &&
              get("rxAck")==0 && get("rxSUCCESS")==N*2,"unexpected traffic");
        report("batch","case",name,"round",rep,"valueB",events.get(0).getValue().length(),"writes",N,
            "copies",verified,"responses",get("rxSUCCESS"),"wireB",get("wire"),
            "requestB",get("wire12")+get("wire13"),"responseB",get("wire21")+get("wire31"),
            "elapsedUs",(end-t0)/1000,"verifiedUs",(verifiedAt-t0)/1000,"digest",HexFormat.of().formatHex(h.digest()));
    }
    void exercise()throws Exception{
        start(2);
        for(String name:profiles)batch(name,0);
        for(int r=1;r<=5;r++)for(int j=0;j<profiles.length;j++)batch(profiles[(j+r-1)%profiles.length],r);
        Process p=new ProcessBuilder("tc","-s","qdisc","show","dev","lo").inheritIO().start();
        check(p.waitFor()==0,"qdisc stats");
    }
    public static void main(String[] args){Lab.run(()->new Batch().exercise());}
}
