/**
 * Simple Authentication Utility for HomePulse Dashboard
 * Handles user authentication with hardcoded users
 */

import crypto from 'crypto';
import { User, Session } from '../types';

// Hardcoded users (in production, use a proper database)
const USERS: Record<string, User & { password: string }> = {
  'admin': {
    username: 'admin',
    password: 'admin123', // In production, store hashed passwords
    role: 'admin',
    name: 'Administrator'
  },
  'user': {
    username: 'user',
    password: 'user123',
    role: 'user',
    name: 'Regular User'
  },
  'demo': {
    username: 'demo',
    password: 'demo123',
    role: 'demo',
    name: 'Demo User'
  }
};

// Simple session storage (in production, use Redis or database)
const sessions = new Map<string, Session>();

export class AuthService {
  private users: Record<string, User & { password: string }>;

  constructor() {
    this.users = USERS;
  }

  /**
   * Authenticate user with username and password
   * @param username - Username
   * @param password - Password
   * @returns User object if valid, null if invalid
   */
  authenticate(username: string, password: string): User | null {
    const user = this.users[username];
    
    if (!user || user.password !== password) {
      return null;
    }

    // Remove password from returned user object
    const { password: _, ...userWithoutPassword } = user;
    return userWithoutPassword;
  }

  /**
   * Create a session for authenticated user
   * @param user - User object
   * @returns Session token
   */
  createSession(user: User): string {
    const token = crypto.randomBytes(32).toString('hex');
    const session: Session = {
      user,
      createdAt: new Date(),
      expiresAt: new Date(Date.now() + 24 * 60 * 60 * 1000) // 24 hours
    };
    
    sessions.set(token, session);
    return token;
  }

  /**
   * Validate session token
   * @param token - Session token
   * @returns User object if valid, null if invalid
   */
  validateSession(token: string): User | null {
    const session = sessions.get(token);
    
    if (!session || new Date() > session.expiresAt) {
      sessions.delete(token);
      return null;
    }

    return session.user;
  }

  /**
   * Destroy session
   * @param token - Session token
   */
  destroySession(token: string): void {
    sessions.delete(token);
  }

  /**
   * Get all available users (for demo purposes)
   * @returns Array of user objects without passwords
   */
  getUsers(): User[] {
    return Object.values(this.users).map(({ password, ...user }) => user);
  }

  /**
   * Clean expired sessions
   */
  cleanExpiredSessions(): void {
    const now = new Date();
    for (const [token, session] of sessions.entries()) {
      if (now > session.expiresAt) {
        sessions.delete(token);
      }
    }
  }
}

// Create singleton instance
const authService = new AuthService();

// Clean expired sessions every hour
setInterval(() => {
  authService.cleanExpiredSessions();
}, 60 * 60 * 1000);

export default authService;
