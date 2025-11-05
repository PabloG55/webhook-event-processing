/**
 * Transformation for Client A ("PropertySystem A")
 * @param {object} rawPayload - The incoming webhook data
 * @returns {object} The transformed data
 */
const transformClientA = (rawPayload) => {
  const parts = (rawPayload.unit_id || '').split('-');
  const buildingId = parts[1] || null;
  const unitNumber = parts[3] || null;

  const leaseStartDate = new Date(rawPayload.lease_start).toISOString();

  return {
    unitNumber: unitNumber,
    buildingId: buildingId,
    resident: {
      fullName: rawPayload.tenant_name,
      leaseStartDate: leaseStartDate,
      rentAmount: rawPayload.monthly_rent,
    },
  };
};

/**
 * Transformation for Client B ("PropertySystem-B")
 * @param {object} rawPayload - The incoming webhook data
 * @returns {object} The transformed data
 */
const transformClientB = (rawPayload) => {
  return {
    property_ref: rawPayload.prop_guid,
    unit_ref: rawPayload.unit_name,
    full_name: `${rawPayload.resident.first_name} ${rawPayload.resident.last_name}`,
    lease_commencement: rawPayload.lease.start_date,
    rent_monthly_usd: rawPayload.lease.rent,
    is_renewal: rawPayload.lease.type === 'renewal',
  };
};

// Main Config

const clientConfig = {
  'client-a': {
    system: 'PropertySystemA',
    transform: transformClientA,
    destinations: [
      {
        type: 'http',
        url: 'https://webhook.site/47ad803d-203b-4e94-87b6-43490492610e',
        headers: { Authorization: 'Bearer client-a-secret-token' },
      },
      {
        type: 'postgres',
        tableName: 'client_a_property_updates',
      },
    ],
  },
  'client-b': {
    system: 'PropertySystem-B',
    transform: transformClientB,
    destinations: [
      {
        type: 'http',
        url: 'https://webhook.site/47ad803d-203b-4e94-87b6-43490492610e',
      },
    ],
  },
};

// Helper Functions

/**
 * Loads all client secrets from the environment variable.
 * @returns {object} { 'client-a': 'secret1', ... }
 */
function getClientSecrets() {
  try {
    return JSON.parse(process.env.CLIENT_SECRETS_JSON);
  } catch (err) {
    console.error('Failed to parse CLIENT_SECRETS_JSON. Check .env file.', err);
    return {};
  }
}

/**
 * Gets the specific secret for a client
 * @param {string} clientId
 * @returns {string|null}
 */
function getSecretForClient(clientId) {
  return getClientSecrets()[clientId] || null;
}

/**
 * Gets the full configuration for a client
 * @param {string} clientId
 * @returns {object|null} The config for that client
 */
function getClientConfig(clientId) {
  return clientConfig[clientId] || null;
}

module.exports = {
  getSecretForClient,
  getClientConfig,
};
