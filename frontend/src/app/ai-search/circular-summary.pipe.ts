import { Pipe, PipeTransform } from '@angular/core';
import { Marked } from 'marked';

// Keep raw HTML and embedded images out of result cards.
const markdown = new Marked({
  breaks: true,
  renderer: { html: () => '', image: () => '' },
});

@Pipe({ name: 'circularSummary', standalone: true })
export class CircularSummaryPipe implements PipeTransform {
  transform(text: string | null | undefined): string {
    return text?.trim() ? markdown.parse(text, { async: false }) : '';
  }
}
