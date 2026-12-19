package cn.kjky.collector.testbed.arms;

import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.*;
import java.util.*;

/** Versioned synthetic ARMS Application Monitoring 2019-08-08 wire contract. Not RAM authentication. */
final class OfficialArmsContract {
    private final ObjectMapper json=new ObjectMapper();
    JsonNode respond(Map<String,String> p,String requestId,ArmsScenarioController.Name scenario) {
        validate(p);
        return "GetTrace".equals(p.get("Action"))?detail(p,requestId,scenario):search(p,requestId,scenario);
    }
    static void validate(Map<String,String> p) {
        if(!Set.of("SearchTracesByPage","GetTrace").contains(p.getOrDefault("Action",""))
                || !"2019-08-08".equals(p.get("Version")) || !"cn-hangzhou".equals(p.get("RegionId")))bad();
        if(!p.containsKey("Signature") || !"HMAC-SHA1".equals(p.get("SignatureMethod"))
                || !"1.0".equals(p.get("SignatureVersion")) || !p.containsKey("SignatureNonce") || !p.containsKey("Timestamp") || !p.containsKey("AccessKeyId"))bad();
        Set<String> common=Set.of("Action","Version","RegionId","AccessKeyId","Signature","SignatureMethod","SignatureVersion","SignatureNonce","Timestamp","Format","SecurityToken");
        boolean detail="GetTrace".equals(p.get("Action"));
        for(String key:p.keySet())if(!common.contains(key) && !Set.of("PageNumber","PageSize","StartTime","EndTime").contains(key)
                && !(detail?key.equals("TraceID"):Set.of("Pid","ServiceName","ServiceIp","OperationName","MinDuration","Reverse","IsError").contains(key)
                    || key.matches("(?:Tags|ExclusionFilters)\\.[1-9][0-9]?\\.(Key|Value)")))bad();
        if(detail && (p.get("TraceID")==null || p.get("TraceID").isBlank()))bad();
        if(!detail || p.get("TraceID").length()!=30 || p.containsKey("StartTime") || p.containsKey("EndTime")) {
            if(num(p,"StartTime",-1)<0 || num(p,"EndTime",-1)<num(p,"StartTime",-1))bad();
        }
        long page=num(p,"PageNumber",1),size=num(p,"PageSize",100);
        if(page<1 || size<1 || size>100 || !detail && page>Integer.MAX_VALUE)bad();
        if(p.containsKey("MinDuration") && num(p,"MinDuration",0)<0)bad();
        for(String key:List.of("Reverse","IsError"))if(p.containsKey(key) && !Set.of("true","false").contains(p.get(key)))bad();
    }
    private JsonNode search(Map<String,String> p,String id,ArmsScenarioController.Name scenario) {
        long start=num(p,"StartTime",0);int page=(int)num(p,"PageNumber",1),size=(int)num(p,"PageSize",100);
        int total=scenario==ArmsScenarioController.Name.EMPTY?0:scenario==ArmsScenarioController.Name.FULL_BOUNDARY?4:scenario==ArmsScenarioController.Name.PAGINATED?5:3;
        var bean=json.createObjectNode().put("PageNumber",page).put("PageSize",size).put("Total",total);var records=bean.putArray("TraceInfos");
        for(int i=0;i<total;i++)if(i/size+1==page && start+100+i<=num(p,"EndTime",0))records.addObject()
                .put("TraceID",trace(start,i)).put("SpanID","s0").put("Timestamp",start+100+i).put("Duration",12)
                .put("OperationName","GET /synthetic").put("ServiceName","rpc-synthetic").put("ServiceIp","127.0.0.1");
        if(scenario==ArmsScenarioController.Name.TRUNCATED)bean.put("Truncated",true);
        return json.createObjectNode().put("RequestId",id).set("PageBean",bean);
    }
    private JsonNode detail(Map<String,String> p,String id,ArmsScenarioController.Name scenario) {
        String trace=p.get("TraceID");long start=trace.matches("rpc[0-9]{13}.*")?Long.parseLong(trace.substring(3,16)):num(p,"StartTime",1_785_722_400_000L);
        long page=num(p,"PageNumber",1);int size=(int)num(p,"PageSize",100);
        var root=json.createObjectNode().put("RequestId",id);var spans=root.putArray("Spans");
        if(scenario==ArmsScenarioController.Name.EMPTY || scenario==ArmsScenarioController.Name.EMPTY_DETAIL)return root;
        if(scenario==ArmsScenarioController.Name.REPEATED_PAGE && page>1)page=1;
        if(page>6)return root;
        int from=(int)((page-1)*size),to=Math.min(5,from+size);
        if(scenario==ArmsScenarioController.Name.PARTIAL_PAGE && page==1)to=Math.min(to,1);
        for(int i=from;i<to;i++) {
            var span=span(trace,start,i);
            if(i==0) {
                var children=span.putArray("Children");
                if(scenario==ArmsScenarioController.Name.NESTED_CHILDREN)children.addArray().add(span(trace,start,1));
                else children.add(span(trace,start,1));
            }
            if(scenario==ArmsScenarioController.Name.SPAN_CONFLICT && i==1)span.put("Duration",999);
            if(scenario==ArmsScenarioController.Name.DUPLICATE_RECORDS && i==1)span=span(trace,start,0);
            spans.add(span);
        }
        if(scenario==ArmsScenarioController.Name.TRUNCATED)root.put("Truncated",true);
        return root;
    }
    private ObjectNode span(String trace,long start,int index) {
        var span=json.createObjectNode().put("TraceID",trace).put("SpanId","s"+index).put("ParentSpanId",index==0?"":"s0")
                .put("Timestamp",start-60000+index).put("Duration",5+index).put("ServiceName","rpc-synthetic")
                .put("ServiceIp","127.0.0.1").put("OperationName","GET /synthetic").put("RpcType",index==0?25:0).put("RpcId","0."+index).put("ResultCode","200");
        span.putArray("TagEntryList").addObject().put("Key","http.status.code").put("Value","200");span.putArray("Children");return span;
    }
    private static String trace(long start,int i) {return i==0?"rpc"+start+"00000000000000":"rpc"+start+"-"+i;}
    private static long num(Map<String,String> p,String key,long fallback) {try{return p.containsKey(key)?Long.parseLong(p.get(key)):fallback;}catch(Exception e){bad();return 0;}}
    private static void bad(){throw new IllegalArgumentException("official ARMS contract rejected");}
}
