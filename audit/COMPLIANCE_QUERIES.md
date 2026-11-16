# Compliance Query Templates

These templates demonstrate how to query the `audit_logs` table for regulatory and compliance requirements (e.g., GDPR, Security Audits).

## 1. Data Access Audit (Who modified policies?)
```sql
SELECT timestamp, changed_by, policy_id, data
FROM policy_versions
WHERE changed_at >= '2026-01-01'
ORDER BY changed_at DESC;
```

## 2. Failed Action Execution Report
```sql
SELECT timestamp, policy_id, event_id, details
FROM audit_logs
WHERE status = 'failure' AND timestamp >= CURRENT_DATE - INTERVAL '7 days';
```

## 3. HVAC Energy Optimization Audit
```sql
SELECT timestamp, action_executed 
FROM audit_logs
WHERE action_executed LIKE '%hvac%' AND status = 'success'
GROUP BY DATE(timestamp);
```

## 4. Specific Device Policy Firing History
```sql
SELECT a.timestamp, p.name as policy_name, a.status
FROM audit_logs a
JOIN policies p ON a.policy_id = p.id
WHERE a.event_id IN (
    SELECT id FROM events WHERE source = 'device_ABC123'
);
```
