package com.assessment.txn.ledger;

import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;

/**
 * Scripted transient failures, keyed by transactionId. Each call to the ledger for that transaction
 * uses up the next scripted fault; once the script is empty, calls succeed.
 * <p>
 * Spec format: {@code TXN-2005:FAIL_AFTER_APPLY*1,TXN-9:FAIL_BEFORE_APPLY*5}
 */
public final class FaultPlan {

    public enum FaultMode {
        /** The call never reached the ledger (connect timeout). Nothing was applied. */
        FAIL_BEFORE_APPLY,
        /** The ledger applied the posting but the acknowledgement was lost (read timeout). */
        FAIL_AFTER_APPLY
    }

    private final Map<String, ConcurrentLinkedDeque<FaultMode>> plan = new ConcurrentHashMap<>();

    public static FaultPlan none() {
        return new FaultPlan();
    }

    public static FaultPlan parse(String spec) {
        FaultPlan p = new FaultPlan();
        p.addSpec(spec);
        return p;
    }

    /**
     * Adds every item of a spec. The whole spec is validated first, so a bad item adds nothing.
     * @return number of scripted faults added
     */
    public int addSpec(String spec) {
        if (spec == null || spec.isBlank()) {
            return 0;
        }
        record Item(String txn, FaultMode mode, int count) { }
        java.util.List<Item> items = new java.util.ArrayList<>();
        for (String raw : spec.split(",")) {
            String trimmed = raw.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            String[] idAndMode = trimmed.split(":", 2);
            if (idAndMode.length != 2 || idAndMode[0].isBlank()) {
                throw new IllegalArgumentException("Invalid fault spec item (expected TXN:MODE[*N])");
            }
            String[] modeAndCount = idAndMode[1].split("\\*", 2);
            FaultMode mode;
            int count;
            try {
                mode = FaultMode.valueOf(modeAndCount[0].trim().toUpperCase(Locale.ROOT));
                count = modeAndCount.length == 2 ? Integer.parseInt(modeAndCount[1].trim()) : 1;
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("Invalid fault mode or count (modes: FAIL_BEFORE_APPLY, FAIL_AFTER_APPLY)");
            }
            if (count < 1 || count > 100) {
                throw new IllegalArgumentException("Fault count must be between 1 and 100");
            }
            items.add(new Item(idAndMode[0].trim(), mode, count));
        }
        int total = 0;
        for (Item i : items) {
            add(i.txn(), i.mode(), i.count());
            total += i.count();
        }
        return total;
    }

    public FaultPlan add(String transactionId, FaultMode mode, int times) {
        ConcurrentLinkedDeque<FaultMode> q = plan.computeIfAbsent(transactionId, k -> new ConcurrentLinkedDeque<>());
        for (int i = 0; i < times; i++) {
            q.add(mode);
        }
        return this;
    }

    /** Removes all scripted faults (simulates the downstream outage ending). */
    public void clear() {
        plan.clear();
    }

    FaultMode next(String transactionId) {
        ConcurrentLinkedDeque<FaultMode> q = plan.get(transactionId);
        return q == null ? null : q.pollFirst();
    }
}
