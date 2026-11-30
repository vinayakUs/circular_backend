import { Component, OnInit, inject } from '@angular/core';
import { DecimalPipe, DatePipe, NgIf, NgFor } from '@angular/common';
import { Router } from '@angular/router';
import { FormsModule } from '@angular/forms';
import { CircularsApiService, Circular, PaginatedCircularsResponse, CountsResponse } from '../services/circulars-api.service';

@Component({
  selector: 'app-home',
  standalone: true,
  imports: [DecimalPipe, DatePipe, NgIf, NgFor, FormsModule],
  templateUrl: './home.component.html',
  styleUrl: './home.component.css'
})
export class HomeComponent implements OnInit {
  private apiService = inject(CircularsApiService);
  private router = inject(Router);
  counts: CountsResponse | null = null;
  circulars: Circular[] = [];
  loadingCounts = true;
  loadingCirculars = true;
  isApiError = false;
  searchQuery = '';
  today: string = new Date().toISOString().split('T')[0];
  todayTotalCount = 0;
  todaySebiCount = 0;
  todayNseCount = 0;
  selectedExchange: 'ALL' | 'SEBI' | 'NSE' = 'ALL';

  get filteredCirculars(): Circular[] {
    if (this.selectedExchange === 'ALL') return this.circulars;
    if (this.selectedExchange === 'SEBI') {
      return this.circulars.filter(circular => circular.source.toUpperCase().startsWith('SEBI'));
    }
    return this.circulars.filter(circular => circular.source.toUpperCase() === 'NSE');
  }

  get emptyCircularMessage(): string {
    if (this.selectedExchange === 'NSE') return 'All quiet at the NSE today';
    if (this.selectedExchange === 'SEBI') return 'All quiet at SEBI today';
    return 'All quiet on the regulatory front today';
  }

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

    this.apiService.getLatestCirculars().subscribe({
      next: (data: PaginatedCircularsResponse) => {
        this.circulars = data.data.circulars;
        this.todayTotalCount = data.pagination.total;
        this.todaySebiCount = this.circulars.filter(c => c.source.toUpperCase().startsWith('SEBI')).length;
        this.todayNseCount = this.circulars.filter(c => c.source.toUpperCase() === 'NSE').length;
        this.loadingCirculars = false;
        this.isApiError = false;
      },
      error: () => {
        this.circulars = [];
        this.todayTotalCount = 0;
        this.loadingCirculars = false;
        this.isApiError = true;
      }
    });
  }

  navigateToCircular(circularId: string): void {
    this.router.navigate(['/circular', circularId]);
  }

  setExchange(exchange: 'ALL' | 'SEBI' | 'NSE'): void {
    this.selectedExchange = exchange;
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
