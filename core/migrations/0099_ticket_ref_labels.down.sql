DELETE FROM system_permission
 WHERE operation IN (md5('/ticket.v1.TicketService/ListFieldOptions'), md5('/ticket.v1.TicketCatalogService/ListFieldSources'));
DELETE FROM system_grant
 WHERE resource_type = 'api'
   AND resource_code IN (md5('/ticket.v1.TicketService/ListFieldOptions'), md5('/ticket.v1.TicketCatalogService/ListFieldSources'));
ALTER TABLE ticket_order DROP COLUMN IF EXISTS ref_labels;
