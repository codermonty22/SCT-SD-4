from flask import Flask, request, jsonify, send_file
from flask_cors import CORS
from flask_limiter import Limiter
from flask_limiter.util import get_remote_address
import sqlite3
import requests
from bs4 import BeautifulSoup
from selenium import webdriver
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
import pandas as pd
import json
import os
import time
import uuid
import threading
import re
from datetime import datetime, timedelta
from fake_useragent import UserAgent
import logging
from dataclasses import dataclass
from typing import Optional, List, Dict
import schedule


# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = Flask(__name__)
CORS(app)

# Rate limiting
limiter = Limiter(
    app=app,
    key_func=get_remote_address,
    default_limits=["1000 per day", "100 per hour"]
)

# =============================================================================
# DATA MODELS
# =============================================================================

@dataclass
class Product:
    name: str
    price: str
    rating: Optional[str] = None
    availability: Optional[str] = None
    image_url: Optional[str] = None
    url: Optional[str] = None
    description: Optional[str] = None
    category: Optional[str] = None
    brand: Optional[str] = None
    reviews_count: Optional[str] = None

@dataclass
class ScrapingJob:
    id: str
    url: str
    settings: dict
    status: str = 'pending'
    progress: int = 0
    error_message: Optional[str] = None

# =============================================================================
# DATABASE MANAGER
# =============================================================================

class DatabaseManager:
    def __init__(self, db_path='scraping_data.db'):
        self.db_path = db_path
        self.init_database()
    
    def init_database(self):
        """Initialize all database tables"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        # Jobs table
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY,
                url TEXT NOT NULL,
                settings TEXT,
                status TEXT DEFAULT 'pending',
                progress INTEGER DEFAULT 0,
                error_message TEXT,
                total_products INTEGER DEFAULT 0,
                successful_extractions INTEGER DEFAULT 0,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                completed_at TIMESTAMP,
                execution_time REAL
            )
        ''')
        
        # Products table
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS products (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                job_id TEXT,
                name TEXT,
                price TEXT,
                price_numeric REAL,
                rating TEXT,
                rating_numeric REAL,
                availability TEXT,
                image_url TEXT,
                url TEXT,
                description TEXT,
                category TEXT,
                brand TEXT,
                reviews_count TEXT,
                extracted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (job_id) REFERENCES jobs (id)
            )
        ''')
        
        # Scheduled jobs table
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS scheduled_jobs (
                id TEXT PRIMARY KEY,
                url TEXT NOT NULL,
                settings TEXT,
                schedule_type TEXT,
                schedule_value TEXT,
                last_run TIMESTAMP,
                next_run TIMESTAMP,
                active BOOLEAN DEFAULT 1,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        # Analytics cache table
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS analytics_cache (
                key TEXT PRIMARY KEY,
                data TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                expires_at TIMESTAMP
            )
        ''')
        
        conn.commit()
        conn.close()
    
    def create_job(self, job_id: str, url: str, settings: dict):
        """Create new scraping job"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        cursor.execute('''
            INSERT INTO jobs (id, url, settings)
            VALUES (?, ?, ?)
        ''', (job_id, url, json.dumps(settings)))
        
        conn.commit()
        conn.close()
    
    def update_job_status(self, job_id: str, status: str, progress: int, 
                         error_message: str = None, execution_time: float = None):
        """Update job status and progress"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        if status == 'completed':
            cursor.execute('''
                UPDATE jobs 
                SET status = ?, progress = ?, completed_at = CURRENT_TIMESTAMP,
                    execution_time = ?
                WHERE id = ?
            ''', (status, progress, execution_time, job_id))
        else:
            cursor.execute('''
                UPDATE jobs 
                SET status = ?, progress = ?, error_message = ?
                WHERE id = ?
            ''', (status, progress, error_message, job_id))
        
        conn.commit()
        conn.close()
    
    def save_product(self, job_id: str, product: Product):
        """Save extracted product data"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        # Extract numeric values
        price_numeric = self._extract_numeric_price(product.price)
        rating_numeric = self._extract_numeric_rating(product.rating)
        
        cursor.execute('''
            INSERT INTO products 
            (job_id, name, price, price_numeric, rating, rating_numeric, 
             availability, image_url, url, description, category, brand, reviews_count)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ''', (
            job_id, product.name, product.price, price_numeric,
            product.rating, rating_numeric, product.availability,
            product.image_url, product.url, product.description,
            product.category, product.brand, product.reviews_count
        ))
        
        conn.commit()
        conn.close()
    
    def get_job_status(self, job_id: str) -> dict:
        """Get comprehensive job status"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        # Get job info
        cursor.execute('SELECT * FROM jobs WHERE id = ?', (job_id,))
        job = cursor.fetchone()
        
        if not job:
            return {"error": "Job not found"}
        
        # Get products
        cursor.execute('''
            SELECT name, price, rating, availability, image_url, url, description,
                   category, brand, reviews_count, extracted_at
            FROM products WHERE job_id = ? ORDER BY id
        ''', (job_id,))
        products = cursor.fetchall()
        
        # Get analytics
        analytics = self._calculate_job_analytics(cursor, job_id)
        
        conn.close()
        
        return {
            "job_id": job[0],
            "url": job[1],
            "settings": json.loads(job[2]) if job[2] else {},
            "status": job[3],
            "progress": job[4],
            "error_message": job[5],
            "total_products": job[6],
            "successful_extractions": job[7],
            "created_at": job[8],
            "completed_at": job[9],
            "execution_time": job[10],
            "products": products,
            "analytics": analytics
        }
    
    def _calculate_job_analytics(self, cursor, job_id: str) -> dict:
        """Calculate analytics for a specific job"""
        cursor.execute('''
            SELECT 
                COUNT(*) as total,
                AVG(price_numeric) as avg_price,
                MIN(price_numeric) as min_price,
                MAX(price_numeric) as max_price,
                AVG(rating_numeric) as avg_rating,
                COUNT(CASE WHEN availability LIKE '%stock%' THEN 1 END) as in_stock_count
            FROM products 
            WHERE job_id = ? AND price_numeric IS NOT NULL
        ''', (job_id,))
        
        stats = cursor.fetchone()
        
        return {
            "total_products": stats[0] or 0,
            "average_price": round(stats[1] or 0, 2),
            "min_price": stats[2] or 0,
            "max_price": stats[3] or 0,
            "average_rating": round(stats[4] or 0, 1),
            "in_stock_percentage": round((stats[5] or 0) / max(stats[0], 1) * 100, 1)
        }
    
    def _extract_numeric_price(self, price_str: str) -> Optional[float]:
        """Extract numeric price value"""
        if not price_str or price_str.lower() == 'n/a':
            return None
        
        match = re.search(r'[\d,]+\.?\d*', price_str.replace(',', ''))
        return float(match.group()) if match else None
    
    def _extract_numeric_rating(self, rating_str: str) -> Optional[float]:
        """Extract numeric rating value"""
        if not rating_str or rating_str.lower() == 'n/a':
            return None
        
        match = re.search(r'(\d+\.?\d*)', rating_str)
        return float(match.group(1)) if match else None

# =============================================================================
# ADVANCED WEB SCRAPER
# =============================================================================

class AdvancedEcommerceScraper:
    def __init__(self, settings: dict = {}):
        self.settings = {
            'extract_names': True,
            'extract_prices': True,
            'extract_ratings': True,
            'extract_descriptions': False,
            'extract_images': False,
            'extract_availability': True,
            'extract_categories': False,
            'extract_brands': False,
            'extract_reviews_count': False,
            'max_products': 25,
            'delay': 2,
            'use_selenium': True,
            'respect_robots': True,
            **settings
        }
        self.db = DatabaseManager()
        self.ua = UserAgent()
        
        # Advanced selectors for different e-commerce platforms
        self.selectors = {
            'amazon': {
                'products': '[data-component-type="s-search-result"]',
                'name': 'h2 span, .a-size-mini span',
                'price': '.a-price-whole, .a-price-fraction',
                'rating': '.a-icon-alt',
                'availability': '.a-size-base-plus',
                # Individual product page selectors
                'product_name': '#productTitle',
                'product_price': '#priceblock_ourprice, #priceblock_dealprice',
                'product_rating': '.a-icon-alt',
                'product_reviews': '#acrCustomerReviewText',
                'product_description': '#productDescription, #feature-bullets',
                'product_images': '.imgTagWrapper img',
                'product_specs': '#productDetails_techSpec_section1 tr',
                'product_category': '#wayfinding-breadcrumbs_feature_div'
            },
            'ebay': {
                'products': '.s-item',
                'name': '.s-item__title',
                'price': '.s-item__price',
                'rating': '.ebay-review-star-rating',
                'availability': '.s-item__purchase-options',
                # Individual product page selectors
                'product_name': 'h1[id*="title"]',
                'product_price': '#prcIsum, #mm-saleDscPrc',
                'product_rating': '.ebay-review-start-rating',
                'product_reviews': '.reviews-star-rating',
                'product_description': '#viTabs_0_is, #tab-panel-0',
                'product_images': '.u-flL img',
                'product_specs': '.u-flL .notranslate',
                'product_category': '#viTabs_0_is'
            },
            'generic': {
                'products': [
                    '.product-item', '.product-card', '.product',
                    '[data-testid*="product"]', '.item', '.listing-item',
                    '.product-tile', '.product-container'
                ],
                'name': [
                    'h1', 'h2', 'h3', 'h4', '.title', '.name',
                    '.product-name', '.product-title', '[data-testid*="name"]'
                ],
                'price': [
                    '.price', '.cost', '.amount', '.product-price',
                    '[data-testid*="price"]', '.price-current'
                ],
                'rating': [
                    '.rating', '.stars', '.score', '.review-score',
                    '[data-testid*="rating"]', '.star-rating'
                ],
                'availability': [
                    '.availability', '.stock', '.in-stock', '.out-of-stock',
                    '.inventory', '.product-availability'
                ],
                # Individual product page selectors
                'product_name': [
                    'h1', '.product-title', '.product-name', '.item-title',
                    '[data-testid*="title"]', '.product-header h1'
                ],
                'product_price': [
                    '.product-price', '.price', '.current-price',
                    '.sale-price', '[data-testid*="price"]', '.price-value'
                ],
                'product_rating': [
                    '.product-rating', '.rating', '.stars',
                    '[data-testid*="rating"]', '.review-rating'
                ],
                'product_reviews': [
                    '.reviews-count', '.review-count', '.customer-reviews',
                    '[data-testid*="reviews"]', '.review-summary'
                ],
                'product_description': [
                    '.product-description', '.description', '.product-details',
                    '.item-description', '[data-testid*="description"]'
                ],
                'product_images': [
                    '.product-images img', '.gallery img', '.product-gallery img',
                    '.image-gallery img', '[data-testid*="image"]'
                ],
                'product_specs': [
                    '.specifications', '.product-specs', '.tech-specs',
                    '.product-details table', '.specs-table'
                ],
                'product_category': [
                    '.breadcrumb', '.category', '.product-category',
                    '.item-category', '[data-testid*="category"]'
                ]
            }
        }
    
    def start_scraping(self, url: str) -> str:
        """Start scraping job in background thread"""
        job_id = str(uuid.uuid4())
        
        # Create job record
        self.db.create_job(job_id, url, self.settings)
        
        # Start scraping in background
        thread = threading.Thread(target=self._scrape_website, args=(job_id, url))
        thread.daemon = True
        thread.start()
        
        return job_id
    
    def _scrape_website(self, job_id: str, url: str):
        """Main scraping logic with advanced features"""
        start_time = time.time()
        
        try:
            self.db.update_job_status(job_id, 'running', 0)
            logger.info(f"Starting scraping job {job_id} for {url}")
            
            # Detect website type
            website_type = self._detect_website_type(url)
            
            if self.settings.get('use_selenium', True):
                products = self._scrape_with_selenium(job_id, url, website_type)
            else:
                products = self._scrape_with_requests(job_id, url, website_type)
            
            execution_time = time.time() - start_time
            
            self.db.update_job_status(job_id, 'completed', 100, 
                                    execution_time=execution_time)
            
            logger.info(f"Scraping job {job_id} completed. Extracted {len(products)} products in {execution_time:.2f}s")
            
        except Exception as e:
            execution_time = time.time() - start_time
            logger.error(f"Scraping job {job_id} failed: {str(e)}")
            self.db.update_job_status(job_id, 'failed', 0, str(e), execution_time)
    
    def _detect_website_type(self, url: str) -> str:
        """Detect e-commerce platform type"""
        domain = url.lower()
        
        if 'amazon' in domain:
            return 'amazon'
        elif 'ebay' in domain:
            return 'ebay'
        elif 'shopify' in domain:
            return 'shopify'
        elif 'woocommerce' in domain:
            return 'woocommerce'
        else:
            return 'generic'
    
    def _scrape_with_selenium(self, job_id: str, url: str, website_type: str) -> List[Product]:
        """Scrape using Selenium with advanced configurations"""
        chrome_options = Options()
        chrome_options.add_argument('--headless')
        chrome_options.add_argument('--no-sandbox')
        chrome_options.add_argument('--disable-dev-shm-usage')
        chrome_options.add_argument('--disable-gpu')
        chrome_options.add_argument('--window-size=1920,1080')
        chrome_options.add_argument(f'--user-agent={self.ua.random}')
        chrome_options.add_argument('--disable-blink-features=AutomationControlled')
        chrome_options.add_experimental_option('excludeSwitches', ['enable-automation'])
        chrome_options.add_experimental_option('useAutomationExtension', False)
        
        driver = webdriver.Chrome(options=chrome_options)
        products = []
        
        try:
            # Anti-detection measures
            driver.execute_script("Object.defineProperty(navigator, 'webdriver', {get: () => undefined})")
            
            driver.get(url)
            time.sleep(3)  # Wait for initial load
            
            # Wait for products to load
            WebDriverWait(driver, 10).until(
                EC.presence_of_element_located((By.TAG_NAME, "body"))
            )
            
            # Scroll to load dynamic content
            self._scroll_page(driver)
            
            # Get product elements
            product_elements = self._find_product_elements(driver, website_type)
            total_products = min(len(product_elements), self.settings['max_products'])
            
            logger.info(f"Found {len(product_elements)} product elements, processing {total_products}")
            
            for i, element in enumerate(product_elements[:total_products]):
                try:
                    product = self._extract_product_data(element, url, website_type)
                    if product and product.name:  # Only save if we got meaningful data
                        self.db.save_product(job_id, product)
                        products.append(product)
                    
                    # Update progress
                    progress = int((i + 1) / total_products * 100)
                    self.db.update_job_status(job_id, 'running', progress)
                    
                    # Delay between requests
                    time.sleep(self.settings['delay'])
                    
                except Exception as e:
                    logger.warning(f"Failed to extract product {i}: {str(e)}")
                    continue
            
        finally:
            driver.quit()
        
        return products
    
    def _scroll_page(self, driver):
        """Scroll page to load dynamic content"""
        # Get initial height
        last_height = driver.execute_script("return document.body.scrollHeight")
        
        while True:
            # Scroll down to bottom
            driver.execute_script("window.scrollTo(0, document.body.scrollHeight);")
            
            # Wait for new content to load
            time.sleep(2)
            
            # Calculate new scroll height
            new_height = driver.execute_script("return document.body.scrollHeight")
            
            if new_height == last_height:
                break
            last_height = new_height
    
    def _find_product_elements(self, driver, website_type: str):
        """Find product elements using website-specific selectors"""
        if website_type in self.selectors and website_type != 'generic':
            selector = self.selectors[website_type]['products']
            return driver.find_elements(By.CSS_SELECTOR, selector)
        
        # Try generic selectors
        for selector in self.selectors['generic']['products']:
            elements = driver.find_elements(By.CSS_SELECTOR, selector)
            if len(elements) > 5:  # Found a good selector
                return elements
        
        return []
    
    def _extract_product_data(self, element, base_url: str, website_type: str) -> Optional[Product]:
        """Extract comprehensive product data"""
        try:
            product = Product(name="", price="")
            
            # Extract name
            if self.settings['extract_names']:
                product.name = self._extract_text_by_selectors(
                    element, self._get_selectors('name', website_type)
                )
            
            # Extract price
            if self.settings['extract_prices']:
                product.price = self._extract_text_by_selectors(
                    element, self._get_selectors('price', website_type)
                )
            
            # Extract rating
            if self.settings['extract_ratings']:
                product.rating = self._extract_text_by_selectors(
                    element, self._get_selectors('rating', website_type)
                )
            
            # Extract availability
            if self.settings['extract_availability']:
                product.availability = self._extract_text_by_selectors(
                    element, self._get_selectors('availability', website_type)
                )
            
            # Extract image URL
            if self.settings['extract_images']:
                try:
                    img_element = element.find_element(By.TAG_NAME, 'img')
                    product.image_url = img_element.get_attribute('src')
                except:
                    pass
            
            # Extract product URL
            try:
                link_element = element.find_element(By.TAG_NAME, 'a')
                href = link_element.get_attribute('href')
                product.url = self._make_absolute_url(base_url, href)
            except:
                pass
            
            # Extract description
            if self.settings['extract_descriptions']:
                desc_selectors = ['.description', '.product-description', '.summary']
                product.description = self._extract_text_by_selectors(element, desc_selectors)
            
            # Extract category
            if self.settings['extract_categories']:
                cat_selectors = ['.category', '.breadcrumb', '.product-category']
                product.category = self._extract_text_by_selectors(element, cat_selectors)
            
            # Extract brand
            if self.settings['extract_brands']:
                brand_selectors = ['.brand', '.manufacturer', '.product-brand']
                product.brand = self._extract_text_by_selectors(element, brand_selectors)
            
            return product if product.name or product.price else None
            
        except Exception as e:
            logger.warning(f"Error extracting product data: {e}")
            return None
    
    def _get_selectors(self, field: str, website_type: str) -> List[str]:
        """Get selectors for specific field and website type"""
        if website_type in self.selectors and field in self.selectors[website_type]:
            selectors = self.selectors[website_type][field]
            return [selectors] if isinstance(selectors, str) else selectors
        
        return self.selectors['generic'].get(field, [])
    
    def _extract_text_by_selectors(self, element, selectors: List[str]) -> str:
        """Extract text using multiple CSS selectors"""
        for selector in selectors:
            try:
                found_element = element.find_element(By.CSS_SELECTOR, selector)
                text = found_element.text.strip()
                if text and text.lower() != 'n/a':
                    return self._clean_text(text)
            except:
                continue
        return "N/A"
    
    def _clean_text(self, text: str) -> str:
        """Clean and normalize extracted text"""
        if not text:
            return ""
        
        # Remove extra whitespace
        text = re.sub(r'\s+', ' ', text.strip())
        
        # Remove unwanted characters but keep essential ones
        text = re.sub(r'[^\w\s\-.,!?$€£₹%★⭐()]', '', text)
        
        return text[:500]  # Limit length
    
    def _make_absolute_url(self, base_url: str, relative_url: str) -> str:
        """Convert relative URL to absolute"""
        if not relative_url:
            return ""

        if relative_url.startswith('http'):
            return relative_url

        from urllib.parse import urljoin
        return urljoin(base_url, relative_url)

    def scrape_individual_product(self, url: str) -> Optional[Product]:
        """Scrape detailed information from individual product page"""
        chrome_options = Options()
        chrome_options.add_argument('--headless')
        chrome_options.add_argument('--no-sandbox')
        chrome_options.add_argument('--disable-dev-shm-usage')
        chrome_options.add_argument('--disable-gpu')
        chrome_options.add_argument('--window-size=1920,1080')
        chrome_options.add_argument(f'--user-agent={self.ua.random}')
        chrome_options.add_argument('--disable-blink-features=AutomationControlled')
        chrome_options.add_experimental_option('excludeSwitches', ['enable-automation'])
        chrome_options.add_experimental_option('useAutomationExtension', False)

        driver = webdriver.Chrome(options=chrome_options)

        try:
            # Anti-detection measures
            driver.execute_script("Object.defineProperty(navigator, 'webdriver', {get: () => undefined})")

            driver.get(url)
            time.sleep(3)  # Wait for page to load

            # Wait for content to load
            WebDriverWait(driver, 10).until(
                EC.presence_of_element_located((By.TAG_NAME, "body"))
            )

            # Detect website type
            website_type = self._detect_website_type(url)

            # Extract detailed product information
            product = self._extract_detailed_product_data(driver, url, website_type)

            return product

        except Exception as e:
            logger.error(f"Error scraping individual product {url}: {str(e)}")
            return None

        finally:
            driver.quit()

    def _extract_detailed_product_data(self, driver, url: str, website_type: str) -> Optional[Product]:
        """Extract comprehensive product data from individual product page"""
        try:
            product = Product(name="", price="", url=url)

            # Extract product name
            if self.settings['extract_names']:
                product.name = self._extract_text_by_selectors_from_page(
                    driver, self._get_selectors('product_name', website_type)
                )

            # Extract product price
            if self.settings['extract_prices']:
                product.price = self._extract_text_by_selectors_from_page(
                    driver, self._get_selectors('product_price', website_type)
                )

            # Extract product rating
            if self.settings['extract_ratings']:
                product.rating = self._extract_text_by_selectors_from_page(
                    driver, self._get_selectors('product_rating', website_type)
                )

            # Extract product reviews count
            if self.settings['extract_reviews_count']:
                product.reviews_count = self._extract_text_by_selectors_from_page(
                    driver, self._get_selectors('product_reviews', website_type)
                )

            # Extract product description
            if self.settings['extract_descriptions']:
                product.description = self._extract_text_by_selectors_from_page(
                    driver, self._get_selectors('product_description', website_type)
                )

            # Extract product images
            if self.settings['extract_images']:
                product.image_url = self._extract_product_images(driver, website_type)

            # Extract product specifications
            if self.settings['extract_categories']:
                product.category = self._extract_text_by_selectors_from_page(
                    driver, self._get_selectors('product_category', website_type)
                )

            # Extract brand information
            if self.settings['extract_brands']:
                product.brand = self._extract_brand_info(driver, website_type)

            # Extract availability
            if self.settings['extract_availability']:
                product.availability = self._extract_availability(driver, website_type)

            return product if product.name or product.price else None

        except Exception as e:
            logger.warning(f"Error extracting detailed product data: {e}")
            return None

    def _extract_text_by_selectors_from_page(self, driver, selectors: List[str]) -> str:
        """Extract text from page using multiple CSS selectors"""
        for selector in selectors:
            try:
                elements = driver.find_elements(By.CSS_SELECTOR, selector)
                for element in elements:
                    text = element.text.strip()
                    if text and text.lower() not in ['n/a', '']:
                        return self._clean_text(text)
            except:
                continue
        return "N/A"

    def _extract_product_images(self, driver, website_type: str) -> str:
        """Extract product image URLs"""
        try:
            selectors = self._get_selectors('product_images', website_type)

            for selector in selectors:
                try:
                    img_elements = driver.find_elements(By.CSS_SELECTOR, selector)
                    if img_elements:
                        # Get the first image URL
                        img_url = img_elements[0].get_attribute('src')
                        if img_url:
                            return img_url
                except:
                    continue

            # Fallback: try to find any image in the main content area
            try:
                main_content = driver.find_element(By.CSS_SELECTOR, 'main, .main-content, #main')
                img_elements = main_content.find_elements(By.TAG_NAME, 'img')
                for img in img_elements:
                    img_url = img.get_attribute('src')
                    if img_url and 'product' in img_url.lower():
                        return img_url
            except:
                pass

        except Exception as e:
            logger.warning(f"Error extracting product images: {e}")

        return "N/A"

    def _extract_brand_info(self, driver, website_type: str) -> str:
        """Extract brand information from product page"""
        try:
            # Try specific brand selectors first
            brand_selectors = ['.brand', '.manufacturer', '.product-brand', '.brand-name']

            for selector in brand_selectors:
                try:
                    element = driver.find_element(By.CSS_SELECTOR, selector)
                    brand_text = element.text.strip()
                    if brand_text:
                        return brand_text
                except:
                    continue

            # Try to extract from meta tags
            try:
                meta_brand = driver.find_element(By.CSS_SELECTOR, 'meta[property="product:brand"]')
                return meta_brand.get_attribute('content')
            except:
                pass

            # Try to extract from structured data
            try:
                scripts = driver.find_elements(By.CSS_SELECTOR, 'script[type="application/ld+json"]')
                for script in scripts:
                    try:
                        data = json.loads(script.get_attribute('innerHTML'))
                        if isinstance(data, dict) and 'brand' in data:
                            brand_data = data['brand']
                            if isinstance(brand_data, dict) and 'name' in brand_data:
                                return brand_data['name']
                            elif isinstance(brand_data, str):
                                return brand_data
                    except:
                        continue
            except:
                pass

        except Exception as e:
            logger.warning(f"Error extracting brand info: {e}")

        return "N/A"

    def _extract_availability(self, driver, website_type: str) -> str:
        """Extract product availability information"""
        try:
            # Try specific availability selectors
            availability_selectors = [
                '.availability', '.stock-status', '.product-availability',
                '.in-stock', '.out-of-stock', '.availability-message'
            ]

            for selector in availability_selectors:
                try:
                    element = driver.find_element(By.CSS_SELECTOR, selector)
                    availability_text = element.text.strip()
                    if availability_text:
                        return availability_text
                except:
                    continue

            # Try to extract from structured data
            try:
                scripts = driver.find_elements(By.CSS_SELECTOR, 'script[type="application/ld+json"]')
                for script in scripts:
                    try:
                        data = json.loads(script.get_attribute('innerHTML'))
                        if isinstance(data, dict) and 'offers' in data:
                            offers = data['offers']
                            if isinstance(offers, dict) and 'availability' in offers:
                                availability = offers['availability']
                                if 'InStock' in availability:
                                    return 'In Stock'
                                elif 'OutOfStock' in availability:
                                    return 'Out of Stock'
                                else:
                                    return availability
                            elif isinstance(offers, list) and offers:
                                offer = offers[0]
                                if isinstance(offer, dict) and 'availability' in offer:
                                    availability = offer['availability']
                                    if 'InStock' in availability:
                                        return 'In Stock'
                                    elif 'OutOfStock' in availability:
                                        return 'Out of Stock'
                                    else:
                                        return availability
                    except:
                        continue
            except:
                pass

            # Check for common out of stock indicators
            page_text = driver.find_element(By.TAG_NAME, 'body').text.lower()
            if 'out of stock' in page_text or 'unavailable' in page_text:
                return 'Out of Stock'
            elif 'in stock' in page_text or 'available' in page_text:
                return 'In Stock'

        except Exception as e:
            logger.warning(f"Error extracting availability: {e}")

        return 'N/A'

# =============================================================================
# EXPORT MANAGER
# =============================================================================

class ExportManager:
    def __init__(self, db_manager: DatabaseManager):
        self.db = db_manager
        self.export_dir = 'data/exports'
        os.makedirs(self.export_dir, exist_ok=True)
    
    def export_data(self, job_id: str, format: str = 'csv') -> str:
        """Export job data with analytics"""
        job_data = self.db.get_job_status(job_id)
        
        if job_data.get('error'):
            raise Exception(job_data['error'])
        
        if format == 'csv':
            return self._export_to_csv(job_id, job_data)
        elif format == 'json':
            return self._export_to_json(job_id, job_data)
        elif format == 'excel':
            return self._export_to_excel(job_id, job_data)
        else:
            raise Exception(f"Unsupported format: {format}")
    
    def _export_to_csv(self, job_id: str, job_data: dict) -> str:
        """Export to CSV with comprehensive data"""
        products = job_data['products']
        
        if not products:
            raise Exception("No products to export")
        
        # Prepare data
        export_data = []
        for p in products:
            export_data.append({
                'Product Name': p[0] or 'N/A',
                'Price': p[1] or 'N/A',
                'Rating': p[2] or 'N/A',
                'Availability': p[3] or 'N/A',
                'Image URL': p[4] or 'N/A',
                'Product URL': p[5] or 'N/A',
                'Description': p[6] or 'N/A',
                'Category': p[7] or 'N/A',
                'Brand': p[8] or 'N/A',
                'Reviews Count': p[9] or 'N/A',
                'Extracted At': p[10] or 'N/A'
            })
        
        df = pd.DataFrame(export_data)
        
        # Generate filename with timestamp
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f'ecommerce_products_{job_id[:8]}_{timestamp}.csv'
        file_path = os.path.join(self.export_dir, filename)
        
        df.to_csv(file_path, index=False, encoding='utf-8')
        
        return file_path
    
    def _export_to_excel(self, job_id: str, job_data: dict) -> str:
        """Export to Excel with multiple sheets and analytics"""
        products = job_data['products']
        analytics = job_data['analytics']
        
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f'ecommerce_analysis_{job_id[:8]}_{timestamp}.xlsx'
        file_path = os.path.join(self.export_dir, filename)
        
        with pd.ExcelWriter(file_path, engine='openpyxl') as writer:
            # Products sheet
            df_products = pd.DataFrame([
                {
                    'Product Name': p[0],
                    'Price': p[1],
                    'Rating': p[2],
                    'Availability': p[3],
                    'Product URL': p[5],
                    'Category': p[7],
                    'Brand': p[8],
                    'Extracted At': p[10]
                }
                for p in products
            ])
            df_products.to_excel(writer, sheet_name='Products', index=False)
            
            # Analytics sheet
            analytics_data = [
                ['Metric', 'Value'],
                ['Total Products', analytics['total_products']],
                ['Average Price', f"${analytics['average_price']}"],
                ['Price Range', f"${analytics['min_price']} - ${analytics['max_price']}"],
                ['Average Rating', analytics['average_rating']],
                ['In Stock %', f"{analytics['in_stock_percentage']}%"],
                ['Extraction Date', datetime.now().strftime("%Y-%m-%d %H:%M:%S")]
            ]
            
            df_analytics = pd.DataFrame(analytics_data[1:], columns=analytics_data[0])
            df_analytics.to_excel(writer, sheet_name='Analytics', index=False)
        
        return file_path

# =============================================================================
# ANALYTICS ENGINE
# =============================================================================

class AnalyticsEngine:
    def __init__(self, db_manager: DatabaseManager):
        self.db = db_manager
    
    def get_dashboard_data(self) -> dict:
        """Get comprehensive dashboard analytics"""
        conn = sqlite3.connect(self.db.db_path)
        
        # Overall statistics
        cursor = conn.cursor()
        cursor.execute('''
            SELECT 
                COUNT(*) as total_jobs,
                COUNT(CASE WHEN status = 'completed' THEN 1 END) as completed_jobs,
                COUNT(CASE WHEN status = 'failed' THEN 1 END) as failed_jobs,
                AVG(execution_time) as avg_execution_time,
                SUM(total_products) as total_products_scraped
            FROM jobs
        ''')
        
        stats = cursor.fetchone()
        
        # Recent activity
        cursor.execute('''
            SELECT url, status, total_products, created_at
            FROM jobs
            ORDER BY created_at DESC
            LIMIT 10
        ''')
        
        recent_jobs = cursor.fetchall()
        
        # Price trends (last 30 days)
        cursor.execute('''
            SELECT DATE(p.extracted_at) as date,
                   AVG(p.price_numeric) as avg_price,
                   COUNT(*) as product_count
            FROM products p
            JOIN jobs j ON p.job_id = j.id
            WHERE p.extracted_at >= DATE('now', '-30 days')
            AND p.price_numeric IS NOT NULL
            GROUP BY DATE(p.extracted_at)
            ORDER BY date
        ''')
        
        price_trends = cursor.fetchall()
        
        conn.close()
        
        return {
            'overview': {
                'total_jobs': stats[0] or 0,
                'completed_jobs': stats[1] or 0,
                'failed_jobs': stats[2] or 0,
                'success_rate': round((stats[1] or 0) / max(stats[0], 1) * 100, 1),
                'avg_execution_time': round(stats[3] or 0, 2),
                'total_products': stats[4] or 0
            },
            'recent_activity': [
                {
                    'url': job[0],
                    'status': job[1],
                    'products': job[2],
                    'date': job[3]
                }
                for job in recent_jobs
            ],
            'price_trends': [
                {
                    'date': trend[0],
                    'avg_price': round(trend[1] or 0, 2),
                    'product_count': trend[2]
                }
                for trend in price_trends
            ]
        }

# =============================================================================
# SCHEDULER
# =============================================================================

class ScrapingScheduler:
    def __init__(self, db_manager: DatabaseManager):
        self.db = db_manager
        self.running = False
    
    def add_scheduled_job(self, url: str, settings: dict, schedule_type: str,
                         schedule_value: str):
        """Add scheduled scraping job"""
        job_id = str(uuid.uuid4())

        conn = sqlite3.connect(self.db.db_path)
        cursor = conn.cursor()

        cursor.execute('''
            INSERT INTO scheduled_jobs
            (id, url, settings, schedule_type, schedule_value)
            VALUES (?, ?, ?, ?, ?)
        ''', (job_id, url, json.dumps(settings), schedule_type, schedule_value))

        conn.commit()
        conn.close()

        return job_id
    
    def start_scheduler(self):
        """Start the background scheduler"""
        self.running = True
        
        def run_scheduler():
            while self.running:
                schedule.run_pending()
                time.sleep(60)  # Check every minute
        
        thread = threading.Thread(target=run_scheduler)
        thread.daemon = True
        thread.start()

# =============================================================================
# FLASK ROUTES
# =============================================================================

# Initialize components
db_manager = DatabaseManager()
export_manager = ExportManager(db_manager)
analytics_engine = AnalyticsEngine(db_manager)
scheduler = ScrapingScheduler(db_manager)

# Start scheduler
scheduler.start_scheduler()

@app.route('/api/health', methods=['GET'])
def health_check():
    """API health check"""
    return jsonify({
        "status": "healthy",
        "timestamp": datetime.now().isoformat(),
        "version": "2.0.0"
    })

@app.route('/api/scrape', methods=['POST'])
@limiter.limit("10 per minute")
def start_scraping():
    """Start new scraping job"""
    try:
        data = request.json
        url = data.get('url', '').strip()
        category = data.get('category', '').strip()
        settings = data.get('settings', {})

        # Validation
        if not url:
            return jsonify({"error": "URL is required"}), 400

        if not url.startswith(('http://', 'https://')):
            return jsonify({"error": "Invalid URL format"}), 400

        # Add category filter to settings if provided
        if category:
            settings['category_filter'] = category

        # Limit max_products to 10
        if 'max_products' in settings:
            settings['max_products'] = min(int(settings['max_products']), 10)
        else:
            settings['max_products'] = 10

        # Start scraping
        scraper = AdvancedEcommerceScraper(settings)
        job_id = scraper.start_scraping(url)

        return jsonify({
            "job_id": job_id,
            "status": "started",
            "message": "Scraping job initiated successfully",
            "estimated_time": settings.get('max_products', 10) * settings.get('delay', 2)
        })

    except Exception as e:
        logger.error(f"Error starting scraping: {str(e)}")
        return jsonify({"error": f"Failed to start scraping: {str(e)}"}), 500

@app.route('/api/scrape/preview', methods=['POST'])
@limiter.limit("5 per minute")
def preview_scraping():
    """Preview scraping with filters and limited results"""
    try:
        data = request.json
        url = data.get('url', '').strip()
        category = data.get('category', '').strip()
        max_products = data.get('max_products', 10)
        settings = data.get('settings', {})

        # Validation
        if not url:
            return jsonify({"error": "URL is required"}), 400

        if not url.startswith(('http://', 'https://')):
            return jsonify({"error": "Invalid URL format"}), 400

        # Limit max_products to 10 for preview
        max_products = min(int(max_products), 10)
        settings['max_products'] = max_products

        # Add category filter to settings if provided
        if category:
            settings['category_filter'] = category

        # Enable category extraction for filtering
        settings['extract_categories'] = True
        settings['extract_ratings'] = True
        settings['extract_reviews_count'] = True

        # Create scraper and perform preview scraping
        scraper = AdvancedEcommerceScraper(settings)

        # Perform quick scraping
        products = scraper._scrape_with_selenium_preview(url, settings)

        # Apply additional filters
        filtered_products = scraper._apply_filters(products, settings)

        # Return preview results
        return jsonify({
            "products": [
                {
                    "name": p.name,
                    "price": p.price,
                    "rating": p.rating,
                    "availability": p.availability,
                    "url": p.url,
                    "category": p.category,
                    "brand": p.brand,
                    "reviews_count": p.reviews_count
                }
                for p in filtered_products[:max_products]
            ],
            "total_found": len(filtered_products),
            "filtered_count": len(filtered_products[:max_products]),
            "filters_applied": {
                "category": category,
                "max_products": max_products
            }
        })

    except Exception as e:
        logger.error(f"Error in preview scraping: {str(e)}")
        return jsonify({"error": f"Failed to preview scraping: {str(e)}"}), 500

@app.route('/api/scrape/status/<job_id>', methods=['GET'])
def get_scraping_status(job_id):
    """Get detailed scraping job status"""
    try:
        status = db_manager.get_job_status(job_id)

        if status.get('error'):
            return jsonify(status), 404

        return jsonify(status)

    except Exception as e:
        logger.error(f"Error getting job status: {str(e)}")
@app.route('/api/export/<job_id>/<format>', methods=['GET'])
def export_data(job_id, format):
    """Export scraped data in various formats"""
    try:
        if format not in ['csv', 'json', 'excel']:
            return jsonify({"error": "Invalid format. Use csv, json, or excel"}), 400
        
        file_path = export_manager.export_data(job_id, format)
        
        return send_file(
            file_path,
            as_attachment=True,
            download_name=os.path.basename(file_path)
        )
        
    except Exception as e:
        logger.error(f"Error exporting data: {str(e)}")
        return jsonify({"error": str(e)}), 500

@app.route('/api/jobs', methods=['GET'])
def get_jobs_history():
    """Get scraping jobs history with pagination"""
    try:
        page = int(request.args.get('page', 1))
        limit = int(request.args.get('limit', 20))
        status_filter = request.args.get('status')
        
        conn = sqlite3.connect(db_manager.db_path)
        cursor = conn.cursor()
        
        # Build query
        where_clause = ""
        params = []
        
        if status_filter:
            where_clause = "WHERE status = ?"
            params.append(status_filter)
        
        # Get total count
        cursor.execute(f"SELECT COUNT(*) FROM jobs {where_clause}", params)
        total_jobs = cursor.fetchone()[0]
        
        # Get jobs with pagination
        offset = (page - 1) * limit
        params.extend([limit, offset])
        
        cursor.execute(f'''
            SELECT id, url, status, progress, total_products, 
                   created_at, completed_at, execution_time
            FROM jobs {where_clause}
            ORDER BY created_at DESC
            LIMIT ? OFFSET ?
        ''', params)
        
        jobs = cursor.fetchall()
        conn.close()
        
        return jsonify({
            "jobs": [
                {
                    "job_id": job[0],
                    "url": job[1],
                    "status": job[2],
                    "progress": job[3],
                    "total_products": job[4],
                    "created_at": job[5],
                    "completed_at": job[6],
                    "execution_time": job[7]
                }
                for job in jobs
            ],
            "pagination": {
                "page": page,
                "limit": limit,
                "total": total_jobs,
                "pages": (total_jobs + limit - 1) // limit
            }
        })
        
    except Exception as e:
        logger.error(f"Error getting jobs history: {str(e)}")
        return jsonify({"error": str(e)}), 500

@app.route('/api/analytics/dashboard', methods=['GET'])
def get_dashboard_analytics():
    """Get comprehensive dashboard analytics"""
    try:
        dashboard_data = analytics_engine.get_dashboard_data()
        return jsonify(dashboard_data)
        
    except Exception as e:
        logger.error(f"Error getting analytics: {str(e)}")
        return jsonify({"error": str(e)}), 500

@app.route('/api/schedule', methods=['POST'])
@limiter.limit("5 per hour")
def schedule_scraping():
    """Schedule recurring scraping job"""
    try:
        data = request.json
        url = data.get('url')
        settings = data.get('settings', {})
        schedule_type = data.get('schedule_type')  # daily, weekly, monthly
        schedule_value = data.get('schedule_value')  # time or day

        if not all([url, schedule_type, schedule_value]):
            return jsonify({"error": "Missing required fields"}), 400

        job_id = scheduler.add_scheduled_job(url, settings, schedule_type, schedule_value)

        return jsonify({
            "scheduled_job_id": job_id,
            "message": "Scraping job scheduled successfully"
        })

    except Exception as e:
        logger.error(f"Error scheduling job: {str(e)}")
        return jsonify({"error": str(e)}), 500

@app.route('/api/jobs/<job_id>', methods=['DELETE'])
def delete_job(job_id):
    """Delete scraping job and its data"""
    try:
        conn = sqlite3.connect(db_manager.db_path)
        cursor = conn.cursor()
        
        # Delete products first (foreign key constraint)
        cursor.execute('DELETE FROM products WHERE job_id = ?', (job_id,))
        
        # Delete job
        cursor.execute('DELETE FROM jobs WHERE id = ?', (job_id,))
        
        if cursor.rowcount == 0:
            return jsonify({"error": "Job not found"}), 404
        
        conn.commit()
        conn.close()
        
        return jsonify({"message": "Job deleted successfully"})
        
    except Exception as e:
        logger.error(f"Error deleting job: {str(e)}")
        return jsonify({"error": str(e)}), 500

@app.route('/api/products/search', methods=['GET'])
def search_products():
    """Search products across all jobs"""
    try:
        query = request.args.get('q', '').strip()
        min_price = request.args.get('min_price', type=float)
        max_price = request.args.get('max_price', type=float)
        min_rating = request.args.get('min_rating', type=float)
        
        conn = sqlite3.connect(db_manager.db_path)
        cursor = conn.cursor()
        
        # Build search query
        where_conditions = []
        params = []
        
        if query:
            where_conditions.append('(name LIKE ? OR description LIKE ?)')
            params.extend([f'%{query}%', f'%{query}%'])
        
        if min_price is not None:
            where_conditions.append('price_numeric >= ?')
            params.append(min_price)
        
        if max_price is not None:
            where_conditions.append('price_numeric <= ?')
            params.append(max_price)
        
        if min_rating is not None:
            where_conditions.append('rating_numeric >= ?')
            params.append(min_rating)
        
        where_clause = ' AND '.join(where_conditions) if where_conditions else '1=1'
        
        cursor.execute(f'''
            SELECT name, price, rating, availability, url, description, extracted_at
            FROM products
            WHERE {where_clause}
            ORDER BY extracted_at DESC
            LIMIT 100
        ''', params)
        
        products = cursor.fetchall()
        conn.close()
        
        return jsonify({
            "products": [
                {
                    "name": p[0],
                    "price": p[1],
                    "rating": p[2],
                    "availability": p[3],
                    "url": p[4],
                    "description": p[5],
                    "extracted_at": p[6]
                }
                for p in products
            ],
            "total_found": len(products)
        })
        
    except Exception as e:
        logger.error(f"Error searching products: {str(e)}")
        return jsonify({"error": str(e)}), 500

@app.route('/api/analytics/price-trends', methods=['GET'])
def get_price_trends():
    """Get price trend analytics"""
    try:
        days = int(request.args.get('days', 30))
        
        conn = sqlite3.connect(db_manager.db_path)
        cursor = conn.cursor()
        
        cursor.execute('''
            SELECT DATE(extracted_at) as date,
                   AVG(price_numeric) as avg_price,
                   MIN(price_numeric) as min_price,
                   MAX(price_numeric) as max_price,
                   COUNT(*) as product_count
            FROM products
            WHERE extracted_at >= DATE('now', '-{} days')
            AND price_numeric IS NOT NULL
            GROUP BY DATE(extracted_at)
            ORDER BY date
        '''.format(days))
        
        trends = cursor.fetchall()
        conn.close()
        
        return jsonify({
            "trends": [
                {
                    "date": t[0],
                    "avg_price": round(t[1] or 0, 2),
                    "min_price": t[2] or 0,
                    "max_price": t[3] or 0,
                    "product_count": t[4]
                }
                for t in trends
            ]
        })
        
    except Exception as e:
        logger.error(f"Error getting price trends: {str(e)}")
        return jsonify({"error": str(e)}), 500

@app.route('/api/templates', methods=['GET'])
def get_scraping_templates():
    """Get pre-configured scraping templates"""
    templates = {
        "amazon_products": {
            "name": "Amazon Products",
            "description": "Optimized for Amazon product pages",
            "settings": {
                "extract_names": True,
                "extract_prices": True,
                "extract_ratings": True,
                "extract_availability": True,
                "extract_images": True,
                "max_products": 50,
                "delay": 3
            }
        },
        "ebay_listings": {
            "name": "eBay Listings",
            "description": "Optimized for eBay auction and buy-it-now listings",
            "settings": {
                "extract_names": True,
                "extract_prices": True,
                "extract_availability": True,
                "max_products": 30,
                "delay": 2
            }
        },
        "shopify_store": {
            "name": "Shopify Store",
            "description": "Generic Shopify store scraping",
            "settings": {
                "extract_names": True,
                "extract_prices": True,
                "extract_ratings": True,
                "extract_descriptions": True,
                "max_products": 25,
                "delay": 2
            }
        }
    }
    
    return jsonify({"templates": templates})

@app.route('/api/validate-url', methods=['POST'])
def validate_url():
    """Validate and analyze target URL"""
    try:
        data = request.json
        url = data.get('url', '').strip()
        
        if not url:
            return jsonify({"error": "URL is required"}), 400
        
        # Basic URL validation
        try:
            response = requests.head(url, timeout=10, allow_redirects=True)
            accessible = response.status_code == 200
        except:
            accessible = False
        
        # Detect website type
        website_type = "generic"
        if 'amazon' in url.lower():
            website_type = "amazon"
        elif 'ebay' in url.lower():
            website_type = "ebay"
        elif 'shopify' in url.lower():
            website_type = "shopify"
        
        return jsonify({
            "valid": accessible,
            "website_type": website_type,
            "accessible": accessible,
            "recommendations": {
                "delay": 3 if website_type == "amazon" else 2,
                "max_products": 50 if accessible else 10
            }
        })
        
    except Exception as e:
        return jsonify({"error": str(e)}), 500

# =============================================================================
# ERROR HANDLERS
# =============================================================================

@app.errorhandler(404)
def not_found(error):
    return jsonify({"error": "Endpoint not found"}), 404

@app.errorhandler(500)
def internal_error(error):
    return jsonify({"error": "Internal server error"}), 500

@app.errorhandler(429)
def ratelimit_handler(e):
    return jsonify({"error": "Rate limit exceeded. Please try again later."}), 429

# =============================================================================
# STARTUP
# =============================================================================

if __name__ == '__main__':
    print("🚀 Starting E-commerce Scraper Backend...")
    print("📊 Dashboard: http://localhost:5000/api/health")
    print("📝 API Documentation: http://localhost:5000/api/")

    # Ensure directories exist
    os.makedirs('data/exports', exist_ok=True)
    os.makedirs('data/logs', exist_ok=True)

    app.run(debug=True, host='0.0.0.0', port=5000, threaded=True)
