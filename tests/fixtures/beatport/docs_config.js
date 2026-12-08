/***/ 231:
/***/ (function(module, __webpack_exports__, __webpack_require__) {

"use strict";
__webpack_require__.r(__webpack_exports__);
/* harmony export (binding) */ __webpack_require__.d(__webpack_exports__, "config", function() { return config; });
var common = __webpack_require__(82);
var config = _objectSpread({}, common, {
  API_CLIENT_ID: 'test-client-id-0GIvkClt'
});
if (typeof window !== 'undefined') {
  window.Config = config;
}

/***/ }),

/***/ 82:
/***/ (function(module, exports) {

var API_VERSION = 'v4';
var LOGIN_URL = "/".concat(API_VERSION, "/auth/login/");
var config = {
  API_HOST: window.API_HOST,
  API_VERSION: API_VERSION,
  IDS_ENDPOINT_AUTH_REDIRECT: '/o/post-message/',
  DOCS_URL: "/".concat(API_VERSION, "/docs/"),
  INTROSPECT_URL: "/".concat(API_VERSION, "/auth/o/introspect/"),
  LOGIN_URL: LOGIN_URL,
  SWAGGER_URL: "/".concat(API_VERSION, "/swagger-ui/json")
};
module.exports = config;

/***/ })
