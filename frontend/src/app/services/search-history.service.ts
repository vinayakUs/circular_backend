import { Injectable, computed, inject, signal } from '@angular/core';
import { AuthService } from './auth.service';

const LIMIT = 10;

@Injectable({ providedIn: 'root' })
export class SearchHistoryService {
  private readonly auth = inject(AuthService);
  private readonly key = computed(() => {
    const user = this.auth.user();
    return 'circular-search:' + (user ? 'user:' + (user.user_db_id || user.username) : 'guest');
  });
  private readonly cache = signal(new Map<string, string[]>());

  readonly recent = computed(() => {
    const key = this.key();
    return this.cache().get(key) ?? this.read(key);
  });

  record(value: string): void {
    const query = value.trim();
    if (!query) return;
    const others = this.recent().filter(item => item.toLowerCase() !== query.toLowerCase());
    this.save([query, ...others].slice(0, LIMIT));
  }

  clear(): void {
    this.save([]);
  }

  private read(key: string): string[] {
    try {
      const stored: unknown = JSON.parse(sessionStorage.getItem(key) ?? '[]');
      return Array.isArray(stored)
        ? stored.filter(item => typeof item === 'string' && item.trim()).slice(0, LIMIT)
        : [];
    } catch {
      return [];
    }
  }

  private save(items: string[]): void {
    const key = this.key();
    this.cache.update(cache => new Map(cache).set(key, items));
    try {
      if (items.length) sessionStorage.setItem(key, JSON.stringify(items));
      else sessionStorage.removeItem(key);
    } catch {
      // Keep both search fields working in memory if browser storage is unavailable.
    }
  }
}
