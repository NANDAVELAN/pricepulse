const TOKEN_KEY = "pricepulse-token";

export const getToken = () => sessionStorage.getItem(TOKEN_KEY);

export function signOut() {
  sessionStorage.removeItem(TOKEN_KEY);
  window.location.reload();
}

// shortcut: no token refresh, so people sign in again when the token ends (12 hours), add refresh if that gets annoying
export async function signIn({ region, clientId, username, password }) {
  const res = await fetch(`https://cognito-idp.${region}.amazonaws.com/`, {
    method: "POST",
    headers: {
      "Content-Type": "application/x-amz-json-1.1",
      "X-Amz-Target": "AWSCognitoIdentityProviderService.InitiateAuth",
    },
    body: JSON.stringify({
      AuthFlow: "USER_PASSWORD_AUTH",
      ClientId: clientId,
      AuthParameters: { USERNAME: username, PASSWORD: password },
    }),
  });
  const data = await res.json();
  if (!res.ok) throw new Error(data.message || "Sign in failed");
  if (!data.AuthenticationResult) throw new Error("This user has no permanent password yet. Set one in AWS first.");
  sessionStorage.setItem(TOKEN_KEY, data.AuthenticationResult.AccessToken);
}
