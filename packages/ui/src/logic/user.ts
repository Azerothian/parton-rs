import { gql } from "../gql";

/** The roles the caller can read (`models.Role`, a connection). */
export const getRolesQuery = gql`
  query getRoles {
    models {
      Role {
        edges {
          node {
            id
            name
          }
        }
      }
    }
  }
`;

export interface RoleSummary {
  id: string | number;
  name: string;
}

export function getRolesResult(
  result: { data?: unknown } | undefined,
): RoleSummary[] {
  const data = result?.data as
    { models?: { Role?: { edges?: { node: RoleSummary }[] } } } | undefined;
  return (data?.models?.Role?.edges ?? []).map(({ node }) => node);
}

/**
 * The signed-in user (the TS `auth` module's class method). A role whose
 * schema has no `classMethods.User.getCurrentUser` gets nothing back, and
 * no request is sent.
 */
export const getCurrentUserQuery = gql`
  query getCurrentUserQuery {
    classMethods {
      User {
        getCurrentUser {
          id
          userName
          firstName
          lastName
          email
          disabled
          role {
            id
            name
          }
        }
      }
    }
  }
`;

export interface CurrentUser {
  id: string | number;
  userName: string;
  firstName?: string | null;
  lastName?: string | null;
  email?: string | null;
  disabled?: boolean;
  role?: { id?: string | number; name: string } | null;
}

export function getCurrentUserResult(
  result: { data?: unknown } | undefined,
): CurrentUser | undefined {
  const data = result?.data as
    | { classMethods?: { User?: { getCurrentUser?: CurrentUser | null } } }
    | undefined;
  return data?.classMethods?.User?.getCurrentUser ?? undefined;
}

/**
 * An admin sets a user's local password (parton-auth-local's `setPassword`,
 * in the admin roles' schemas only; it runs as a system workflow). Users
 * change their own through forgot / reset password.
 */
export const setPasswordMutation = gql`
  mutation setPassword($userId: Int!, $password: String!) {
    setPassword(userId: $userId, password: $password)
  }
`;
