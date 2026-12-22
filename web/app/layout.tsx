import type { Metadata, Viewport } from 'next';
import '@fontsource-variable/archivo/wdth.css';
import '@fontsource/ibm-plex-mono/400.css';
import './globals.css';
import { profile } from '@/lib/profile';

export const metadata: Metadata = {
  title: profile.name ? `ClickCart data platform by ${profile.name}` : 'ClickCart data platform',
  description: 'Press a button and watch orders move through a working data pipeline on AWS, Spark, Airflow, Kafka and Snowflake.',
};
export const viewport: Viewport = { themeColor: '#cfdde3' };

export default function RootLayout({ children }: { children: React.ReactNode }) {
  return <html lang="en"><body>{children}</body></html>;
}
