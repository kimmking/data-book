package kimmking;

import org.apache.flink.table.functions.ScalarFunction;

/** 第 14 章 POC：按客户等级返回手续费档位。
 *  用法：SELECT k, fee_tier(seg) FROM ...
 *  编译：javac -cp <flink-table-api-java-uber-1.19.1.jar> kimmking/FeeTierUDF.java
 */
public class FeeTierUDF extends ScalarFunction {
    public String eval(String seg) {
        if (seg == null) return "UNKNOWN";
        switch (seg) {
            case "A": return "TIER_1";
            case "B": return "TIER_2";
            case "C": return "TIER_3";
            default:  return "UNKNOWN";
        }
    }
}
