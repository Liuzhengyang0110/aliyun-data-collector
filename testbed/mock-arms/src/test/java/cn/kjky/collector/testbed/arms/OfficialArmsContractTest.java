package cn.kjky.collector.testbed.arms;

import com.fasterxml.jackson.databind.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.util.*;
import static org.assertj.core.api.Assertions.*;

class OfficialArmsContractTest {
    Map<String,String> request(String action) {
        var p=new HashMap<String,String>();p.put("Action",action);p.put("Version","2019-08-08");p.put("RegionId","cn-hangzhou");
        p.put("AccessKeyId","fake-id");p.put("Signature","fake-signature");p.put("SignatureMethod","HMAC-SHA1");p.put("SignatureVersion","1.0");p.put("SignatureNonce","nonce");p.put("Timestamp","2026-10-29T00:00:00Z");
        p.put("PageSize","2");p.put("PageNumber","1");p.put("StartTime","1785722400000");p.put("EndTime","1785722459999");return p;
    }
    @Test void explicitModePreservesLegacyDefaultAndForbidsExistingPort() {
        assertThat(new MockArmsConfig("127.0.0.1",0,null,null,null).contractMode()).isEqualTo("LEGACY_V1");
        assertThatThrownBy(()->new MockArmsConfig("0.0.0.0",0,null,null,null,MockArmsConfig.OFFICIAL)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(()->new MockArmsConfig("127.0.0.1",9410,null,null,null,MockArmsConfig.OFFICIAL)).isInstanceOf(IllegalArgumentException.class);
    }
    @ParameterizedTest @ValueSource(strings={"Version","RegionId","StartTime","EndTime","Signature","Action"})
    void rejectsMissingRequiredRpcParameters(String key) {
        var p=request("SearchTracesByPage");p.remove(key);assertThatThrownBy(()->OfficialArmsContract.validate(p)).isInstanceOf(IllegalArgumentException.class);
    }
    @Test void conditionalTraceTimesAndPageSizeAreEnforced() {
        var p=request("GetTrace");p.put("TraceID","a".repeat(30));p.remove("StartTime");p.remove("EndTime");OfficialArmsContract.validate(p);
        p.put("TraceID","a".repeat(32));assertThatThrownBy(()->OfficialArmsContract.validate(p)).isInstanceOf(IllegalArgumentException.class);
        var invalid=request("SearchTracesByPage");invalid.put("PageSize","101");assertThatThrownBy(()->OfficialArmsContract.validate(invalid)).isInstanceOf(IllegalArgumentException.class);
    }
    @Test void repeatableOfficialSamplesHaveFiveDistinctSpansChildrenAndCrossWindowMilliseconds() {
        var contract=new OfficialArmsContract();var p=request("SearchTracesByPage");
        var search=contract.respond(p,"req",ArmsScenarioController.Name.NORMAL);assertThat(search.at("/PageBean/Total").asInt()).isEqualTo(3);
        assertThat(search.at("/PageBean/TraceInfos")).hasSize(2);
        String trace=search.at("/PageBean/TraceInfos/0/TraceID").asText();assertThat(trace).hasSize(30);
        p=request("GetTrace");p.put("TraceID",trace);var spans=new ArrayList<JsonNode>();
        for(int page=1;page<=4;page++) {p.put("PageNumber",""+page);var response=contract.respond(p,"req",ArmsScenarioController.Name.NORMAL);response.path("Spans").forEach(spans::add);assertThat(response.path("Spans").size()).isEqualTo(page<3?2:page==3?1:0);}
        assertThat(spans).hasSize(5);assertThat(spans.get(0).path("Children")).hasSize(1);
        assertThat(spans).allMatch(s->s.path("Timestamp").asLong()<1785722400000L && s.path("RpcType").isInt() && s.path("TagEntryList").isArray());
        assertThat(contract.respond(p,"req",ArmsScenarioController.Name.NORMAL)).isEqualTo(contract.respond(p,"req",ArmsScenarioController.Name.NORMAL));
    }
    @Test void requestJournalIsAnAllowlistedSummaryEvenForUnknownCredentialNames() {
        var log=new RequestJournal();var p=request("GetTrace");p.put("TraceID","private-id");p.put("weird-secret","private-marker");p.put("Authorization","private-auth");log.add("POST","/","GetTrace",p);
        assertThat(log.snapshot().toString()).doesNotContain("private","Signature","AccessKey","Authorization","weird-secret");
    }
    @Test void detailPageNumberIsLongWhileSearchPageNumberIsInteger() {
        var p=request("GetTrace");p.put("TraceID","a".repeat(30));p.put("PageNumber","2147483648");
        assertThat(new OfficialArmsContract().respond(p,"req",ArmsScenarioController.Name.NORMAL).path("Spans")).isEmpty();
        p.put("Action","SearchTracesByPage");assertThatThrownBy(()->OfficialArmsContract.validate(p)).isInstanceOf(IllegalArgumentException.class);
    }
}
