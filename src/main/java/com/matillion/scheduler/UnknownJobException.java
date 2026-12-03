package com.matillion.scheduler;

/**
 * Thrown by {@link JobScheduler#status} for a {@link JobId} this scheduler has never
 * issued, or whose terminal record has since been evicted to stay within the bounded
 * retention budget (C3).
 *
 * <p>Distinguishing "I never heard of this job" from the four lifecycle states keeps
 * {@link JobStatus} honest: inventing an {@code UNKNOWN} constant would force every
 * {@code switch} over the status of a live job to handle a case that cannot occur.
 */
public class UnknownJobException extends IllegalArgumentException {

    private static final long serialVersionUID = 1L;

    public UnknownJobException(JobId id) {
        super("unknown or no-longer-retained job " + id);
    }
}
