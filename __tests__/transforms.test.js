const { getClientConfig } = require("../config/clients");

describe("Client transforms", () => {
  test("client-a transforms PropertySystem A payload correctly", () => {
    const cfg = getClientConfig("client-a");
    expect(cfg).toBeTruthy();
    const input = {
      unit_id: "bldg-123-unit-45",
      tenant_name: "John Smith",
      lease_start: "2024-01-01",
      monthly_rent: 2500,
    };
    const out = cfg.transform(input);
    expect(out).toMatchObject({
      unitNumber: "45",
      buildingId: "123",
      resident: {
        fullName: "John Smith",
        rentAmount: 2500,
      },
    });
    expect(new Date(out.resident.leaseStartDate).toISOString()).toBe(
      "2024-01-01T00:00:00.000Z"
    );
  });

  test("client-b transforms PropertySystem-B payload", () => {
    const cfg = getClientConfig("client-b");
    const input = {
      prop_guid: "prop-123",
      unit_name: "Unit 45",
      resident: { first_name: "John", last_name: "Smith" },
      lease: { start_date: "2024-01-01", rent: 2500, type: "renewal" },
    };
    const out = cfg.transform(input);
    expect(out).toEqual({
      property_ref: "prop-123",
      unit_ref: "Unit 45",
      full_name: "John Smith",
      lease_commencement: "2024-01-01",
      rent_monthly_usd: 2500,
      is_renewal: true,
    });
  });
});
