// LoRaWAN speed and signal of a sensor's latest uplink: [spreading factor, RSSI, SNR].
// Loaded by the page and by the server.
(function (exports) {
    exports.formatRadio = function (radio) {
        const [sf, rssi, snr] = radio || [];
        if (sf == null) return '';
        return `SF${sf}` + (rssi == null ? '' : `, ${rssi} dBm`) + (snr == null ? '' : `, SNR ${snr}`);
    };
    // A reducer over a sensor's latest rows, one per reading type: the newest wins.
    exports.latestRadio = (newest, row) => (!newest || row.latest_timestamp > newest.latest_timestamp ? row : newest);
})(typeof module === 'object' ? module.exports : window);
