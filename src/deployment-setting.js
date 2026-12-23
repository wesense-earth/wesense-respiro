/**
 * The one definition of "readings from the device's current setting".
 *
 * A sensor moved from indoors to outdoors (or back) must not bring its old readings along, so every
 * query that turns readings into environmental values (history, trends, sparklines, regional shading)
 * adds this condition. Outdoor and mixed count as the same setting. Battery readings describe the
 * device, not the air, so they are always kept.
 *
 * A reading counts if it carries no setting, or if its own setting is on the same side (indoor or not)
 * as the device's latest reported setting (wesense.device_reported_types, migration 010).
 *
 * A pressure outside 300-1100 hPa is a sensor or driver fault, not the air, so it never counts.
 *
 * @param {string} alias - table alias of sensor_readings in the query, if it has one
 */
function sameSetting(alias = '') {
    const c = alias ? `${alias}.` : '';
    return `(${c}reading_type != 'pressure' OR ${c}value BETWEEN 300 AND 1100)
        AND (${c}deployment_type = '' OR ${c}reading_type IN ('battery_level', 'voltage')
        OR (${c}deployment_type = 'INDOOR') = (${c}device_id IN (
            SELECT device_id FROM wesense.device_reported_types
            GROUP BY device_id HAVING argMaxIfMerge(type_state) = 'INDOOR')))`;
}

module.exports = { sameSetting };
