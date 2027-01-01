-- Run once, with all panel instances stopped, only when returning from a real rc.1 rollback.
-- rc.1 did not record stage crossings. Keep its cooldown log and all new delivery receipts.
-- The upgraded worker will establish one current baseline per eligible subject and metric.
START TRANSACTION;
UPDATE telegram_reminder_event
SET status='CANCELLED', lease_token=NULL, lease_until=NULL
WHERE status IN ('PENDING','SENDING');
UPDATE telegram_reminder_state
SET cycle_no=cycle_no+1, epoch=-1, skipped=0, next_due_at=NULL, natural_expiry=NULL;
COMMIT;
