/** @type {import('jest').Config} */
module.exports = {
  testEnvironment: "node",
  roots: ["<rootDir>/__tests__"],
  collectCoverageFrom: [
    "config/**/*.js",
    "services/**/*.js",
    "!**/node_modules/**",
  ],
};
