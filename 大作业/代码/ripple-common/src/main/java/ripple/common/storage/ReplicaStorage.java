package ripple.common.storage;

import ripple.common.entity.AbstractMessage;
import ripple.common.entity.UpdateMessage;
import java.util.List;

/** A node must commit both the local update and its delivery obligations before replying. */
public interface ReplicaStorage extends Storage {
    long nextTimestamp();

    enum Write { INSERTED, ALREADY_COMMITTED, REJECTED }

    /** Non-null targets identify a local origin. A forwarded delta may include its full base. */
    Write accept(AbstractMessage message, List<Integer> targets, UpdateMessage repairBase);
}
