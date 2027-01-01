package store

// OriginSQL reads the immutable node instance pinned when the operation
// was registered. Older imports have no Origins map. Their cursors and
// the takeover inventory are checked independently. r and o are the
// resource and engine_operation aliases.
const OriginSQL = `IF(JSON_VALID(o.new_plan),JSON_UNQUOTE(JSON_EXTRACT(o.new_plan,CONCAT('$.Origins."',r.node_id,'".InstanceID'))),NULL)`
