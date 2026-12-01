DROP TABLE IF EXISTS ticket_action;
ALTER TABLE ticket_order DROP COLUMN IF EXISTS complete_action;
ALTER TABLE ticket_template DROP COLUMN IF EXISTS complete_action;
ALTER TABLE ticket_template DROP COLUMN IF EXISTS handler_dept_id;
