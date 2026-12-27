/**
 * Air pressure reduced to sea level (ICAO standard atmosphere), as weather maps show it, so that
 * altitude does not read as weather. Readings without an altitude cannot be reduced and are left
 * out; 0 is what a device with no altitude fix reports. Stored readings are never changed.
 *
 * @param {string} alias - table alias of sensor_readings in the query, if it has one
 */
function seaLevelPressure(alias = '') {
    const c = alias ? `${alias}.` : '';
    return {
        value: `${c}value * pow(1 - ${c}altitude / 44330, -5.255)`,
        condition: `${c}altitude IS NOT NULL AND ${c}altitude != 0 AND ${c}altitude < 9000`
    };
}

// Outside the coldest and hottest air ever measured on Earth: a faulty sensor, not weather
const POSSIBLE_TEMPERATURE = 'value BETWEEN -90 AND 60';

/**
 * The table the map's region shading reads: the readings themselves, except that pressure is
 * shaded at sea level and impossible temperatures are left out, so one faulty sensor cannot
 * colour a whole region. Stored readings are never changed.
 */
function shadingReadings(metric) {
    if (metric === 'temperature') {
        return `(SELECT * FROM wesense.sensor_readings
        WHERE reading_type = 'temperature' AND ${POSSIBLE_TEMPERATURE})`;
    }
    if (metric !== 'pressure') return 'wesense.sensor_readings';
    const { value, condition } = seaLevelPressure();
    return `(SELECT * REPLACE (${value} AS value) FROM wesense.sensor_readings
        WHERE reading_type = 'pressure' AND ${condition})`;
}

module.exports = { seaLevelPressure, shadingReadings };
