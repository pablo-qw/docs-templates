import { TestBed } from '@angular/core/testing';
import { App } from './app';
import { DOCUMENTS } from './models/document-file.model';

describe('App', () => {
  beforeEach(async () => {
    await TestBed.configureTestingModule({
      imports: [App],
    }).compileComponents();
  });

  it('should create the app', () => {
    const fixture = TestBed.createComponent(App);
    const app = fixture.componentInstance;

    expect(app).toBeTruthy();
  });

  it('should render the page title', async () => {
    const fixture = TestBed.createComponent(App);
    await fixture.whenStable();
    const compiled = fixture.nativeElement as HTMLElement;

    expect(compiled.querySelector('h1')?.textContent).toContain('Documentos e Templates');
  });

  it('should list every document in docs', async () => {
    const fixture = TestBed.createComponent(App);
    await fixture.whenStable();
    const compiled = fixture.nativeElement as HTMLElement;

    const listedNames = Array.from(compiled.querySelectorAll('.file-card__name')).map((name) =>
      name.textContent?.trim(),
    );

    expect(listedNames).toHaveLength(DOCUMENTS.length);
    for (const file of DOCUMENTS) {
      expect(listedNames).toContain(file.name);
    }
  });
});
