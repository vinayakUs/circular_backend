import { Component, OnInit, inject } from '@angular/core';
import { DecimalPipe, DatePipe, NgIf, NgFor } from '@angular/common';
import { Router, RouterLink } from '@angular/router';
import { FormsModule } from '@angular/forms';
import { CircularsApiService, CircularListItem, CountsResponse } from '../services/circulars-api.service';

@Component({
  selector: 'app-home',
  standalone: true,
  imports: [DecimalPipe, DatePipe, NgIf, NgFor, FormsModule, RouterLink],
  templateUrl: './home.component.html',
  styleUrl: './home.component.css'
})
export class HomeComponent implements OnInit {
  private apiService = inject(CircularsApiService);
  private router = inject(Router);
  counts: CountsResponse | null = null;
  circulars: CircularListItem[] = [];
  loadingCounts = true;
  loadingCirculars = true;
  isApiError = false;
  searchQuery = '';

  ngOnInit(): void {
    this.apiService.getCounts().subscribe({
      next: (data) => {
        this.counts = data;
        this.loadingCounts = false;
      },
      error: () => {
        this.counts = null;
        this.loadingCounts = false;
      }
    });

    const now = new Date();
    const dateFormat = new Intl.DateTimeFormat('en-CA', { timeZone: 'Asia/Kolkata' });
    const today = dateFormat.format(now);
    const start = new Date(now);
    start.setUTCDate(start.getUTCDate() - 6);

    this.apiService.getCircularsv2({
      from_date: dateFormat.format(start),
      to_date: today,
      limit: 100,
      offset: 0,
    }).subscribe({
      next: ({ data }) => {
        // The API returns newest issues first across all sources.
        const todayCount = data.circulars.filter(c => c.issue_date === today).length;
        this.circulars = data.circulars.slice(0, Math.max(10, todayCount));
        this.loadingCirculars = false;
        this.isApiError = false;
      },
      error: () => {
        this.circulars = [];
        this.loadingCirculars = false;
        this.isApiError = true;
      }
    });
  }

  navigateToCircular(circularId: string): void {
    this.router.navigate(['/circular', circularId]);
  }

  sourceLabel(source: string): string {
    return source.toUpperCase() === 'SEBI_MASTER' ? 'SEBI MASTER' : source;
  }

  onSearch(): void {
    if (this.searchQuery.trim()) {
      this.router.navigate(['/ai-search'], {
        queryParams: {
          q: this.searchQuery.trim(),
        }
      });
    }
  }
}
