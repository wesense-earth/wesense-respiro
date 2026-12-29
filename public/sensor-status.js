// How a sensor's reporting looks from the age of its newest reading: 'live' inside its source's
// limit, 'late' past it, 'lost' once it has been quiet for hours.
(function (exports) {
    exports.reportStatus = (ageMs, liveMs) =>
        ageMs < liveMs ? 'live' : ageMs < Math.max(2 * 60 * 60 * 1000, 3 * liveMs) ? 'late' : 'lost';
})(typeof module === 'object' ? module.exports : window);
