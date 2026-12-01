def test_register_login_and_me_flow(client):
    reg_resp = client.post(
        "/api/v1/auth/register",
        json={"email": "yash@example.com", "password": "StrongPassword123!", "full_name": "Yash Bansal"},
    )
    assert reg_resp.status_code == 200
    data = reg_resp.json()
    assert data["user"]["email"] == "yash@example.com"
    assert "access_token" in data

    token = data["access_token"]
    me_resp = client.get("/api/v1/auth/me", headers={"Authorization": f"Bearer {token}"})
    assert me_resp.status_code == 200
    assert me_resp.json()["full_name"] == "Yash Bansal"

    # Duplicate email rejected
    dup_resp = client.post(
        "/api/v1/auth/register",
        json={"email": "yash@example.com", "password": "StrongPassword123!", "full_name": "Yash Bansal"},
    )
    assert dup_resp.status_code == 400


def test_unauthorized_profile_access_blocked(client):
    resp = client.get("/api/v1/profile")
    assert resp.status_code == 401