import boto3
import bs4.element
import calendar
import chardet
import csv
import datetime
import logging
import os
import pandas as pd
import random
import re
import selenium.common.exceptions
import time
import sys, traceback
from botocore.exceptions import ClientError
from bs4 import BeautifulSoup
from copy import deepcopy
from datetime import date
from datetime import datetime
from datetime import timedelta
from dotenv import load_dotenv
from kafka.errors import NoBrokersAvailable
from kafka.errors import KafkaTimeoutError
from kafka.errors import MessageSizeTooLargeError
from pandas.errors import ParserError
from pendulum import timezone
from selenium.webdriver.common.keys import Keys
from selenium.webdriver.common.by import By
from selenium.webdriver.common.alert import Alert
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.common.action_chains import ActionChains as AC
from selenium.common.exceptions import TimeoutException, InvalidSessionIdException
from selenium.common.exceptions import UnexpectedAlertPresentException, WebDriverException
from sqlalchemy.exc import DatabaseError
from tqdm import tqdm
from tqdm.auto import trange
from gsmls.utility_func import (
    create_sql_engine,
    create_kafka_producer, logger_decorator,
    create_selenium_webdriver, get_filepath
)
from gsmls.utility_func import get_us_pw


class GSMLS:

    def __init__(self, prop_type, remote=True, timeframe="current"):
        self.remote = remote
        self.prop_type = prop_type
        self.counties = {}
        self.municipalities = {}
        self.window_ids = {}
        self.rows_counted = {"RES": 0, "MUL": 0, "LND": 0, "RNT": 0, "TAX": 0}
        self.level_set = {'quarterly': 0, 'monthly': 0, 'weekly': 0}
        self.download_log = GSMLS.create_download_log()
        self.engine = create_sql_engine("gsmls", remote=True)
        self.last_scraped_qtr = None
        self.last_scraped_year = None
        self.last_scraped_county = None
        self.last_scraped_muni = None
        self.last_scraped_property_type = None
        self.last_timeframe = None
        self.start_date = None
        self.finished = None
        self.timeframe = timeframe
        self.alt_split_type = None
        self.load_metadata(first_run="Yes")

    """ 
    ______________________________________________________________________________________________________________
                            Use this section to house the instance, class and static functions
    ______________________________________________________________________________________________________________
    """

    def all_historical_data_scraped(self):

        query = f"""
            SELECT * FROM backfill_event_log
            WHERE year_ = 1995 AND county = 30
            AND municipality = 'White Twp.'
            AND finished = 'Yes' AND property_type = '{self.prop_type}'
            ORDER BY id DESC;
        """

        df = pd.read_sql_query(query, con=self.engine)

        if df.empty:
            return False
        else:
            return True

    def assign_timeframe(self, idx=None, year=None):

        if idx is None:
            target_year = self.last_scraped_year
        else:
            target_year = year

        if target_year == datetime.now().year:
            print(f' ==== UPDATING DATA TIMEFRAME FROM {self.timeframe} TO current ==== ')
            self.timeframe = "current"
            if self.all_historical_data_scraped() is True or self.last_timeframe == 'current_max':
                self.timeframe = "current_max"
        elif target_year == datetime.now().year - 1:
            print(f' ==== UPDATING DATA TIMEFRAME FROM {self.timeframe} TO mixed ==== ')
            self.timeframe = "mixed"
        elif target_year <= datetime.now().year - 2:
            self.timeframe = "historic"
            if year == 1994:
                self.timeframe = "current_max"
                self.last_scraped_year = None
                self.set_start_date()
        elif target_year > datetime.now().year:
            raise AssertionError(' ==== TARGET YEAR IS GREATER THAN THE CURRENT YEAR ==== ')

    def change_instance_var(self, key_name):

        if key_name == 'year':
            self.last_scraped_year = None

        elif key_name == 'county':
            self.last_scraped_county = None

        elif key_name == 'municipality':
            self.last_scraped_muni = None

    @staticmethod
    def clean_address(address, streetnum=None, zipcode=None):

        if (streetnum is not None) and (zipcode is not None):

            if "." in streetnum:
                streetnum = streetnum.split(".")[0]

            if zipcode[0] != "0" and len(zipcode) == 4:
                zipcode = "0" + zipcode

            return f"{streetnum} {address} {zipcode}"

        else:
            target = address.split(",")
            raw_address = " ".join(target[0].rstrip("*").strip().split(" "))
            city = target[1].rstrip("*").strip()
            raw_address = " ".join([i.strip() for i in raw_address.split("\xa0")])
            clean_address = ", ".join([raw_address, city])

            return clean_address

    def click_target_tab(self, target_name, driver_var):

        target_dict = {"County": 1, "Status": 2, "Town": 3, "Property_Type": 8}

        GSMLS.explicit_page_load("Target Tabs", driver_var)

        # Locate and click the County tab
        if self.prop_type == "TAX" and target_name == "Town":
            x_path = f'//*[@id="advance-search-fields"]/li[2]'
        else:
            x_path = f'//*[@id="advance-search-fields"]/li[{target_dict[target_name]}]'

        property_tab = WebDriverWait(driver_var, 30).until(
            EC.presence_of_element_located((By.XPATH, x_path))
        )
        property_tab.click()
        time.sleep(1)

    def click_property_type(self, driver_var):

        # Locate and click the property type in the Advanced Search
        x_path = f"//select[@id='ptype']"
        property_menu = WebDriverWait(driver_var, 30).until(
            EC.presence_of_element_located((By.XPATH, x_path))
        )
        property_menu.click()
        choice_path = f"//option[@value='{self.prop_type}']"
        WebDriverWait(driver_var, 30).until(
            EC.presence_of_element_located((By.XPATH, choice_path))
        ).click()
        time.sleep(1)

    @staticmethod
    def create_download_log():

        clean_log = {
            "Year_": [],
            "Quarter": [],
            "County": [],
            "Municipality": [],
            "Initiated": [],
            "Results_Found": [],
            "Finished": [],
            "Rows_Produced": [],
            "Start_Date": [],
            "Date_Produced": [],
            "Property_Type": [],
            "Timeframe": [],
            "Split_Type": [],
            "Split_Index": [],
            "Expected_Data": [],
            "File_Type": [],
            "Data_Lake_Storage": []
        }

        return clean_log

    def create_filename(self, base_path=None, **kwargs):

        if base_path is None:

            if kwargs['split_data'] is False:

                filename = " ".join([kwargs["Municipality"].rstrip("."),
                                     kwargs["County_Name"], "Q" + str(kwargs["Qtr"]) + str(kwargs["Year"]),
                                     f"{self.prop_type} Sales GSMLS"])

                if len(filename) >= 50:

                    filename = " ".join([kwargs["Municipality"].rstrip("."),
                                         kwargs["County_Name"], "Q" + str(kwargs["Year"]),
                                         f"{self.prop_type} Sales GSMLS"])

            else:
                # New names need to be made so the same filename isnt being rewritten over, possibly corrupting data
                filename = " ".join([kwargs["Municipality"].rstrip("."),
                                     kwargs["County_Name"], str(kwargs["New_Qtr"]) + str(kwargs["Year"]),
                                     f"{self.prop_type} Sales GSMLS"])

                if len(filename) >= 50:

                    filename = " ".join([kwargs["Municipality"].rstrip("."),
                                         kwargs["County_Name"], str(kwargs["New_Qtr"]) + str(kwargs["Year"]),
                                         f"{self.prop_type} 0 0"])
            return filename

        else:

            return os.path.join(base_path, kwargs["Filename"])

    @staticmethod
    def create_s3_document_path(file_type: str, address: str | None = None, document_type: str | None = None, **kwargs):

        if file_type == 'pdf':
            filename = f'{address.title()}_{document_type}.{file_type}'
            return os.path.join(kwargs['County_Name'], kwargs['Municipality'],
                                str(kwargs['Year']), document_type, filename)

        elif file_type in ['tsv', 'xls']:
            filename = f'{kwargs["Filename"]}.{file_type}'
            return os.path.join(kwargs["County_Name"], kwargs["Municipality"],
                                str(kwargs["Year"]), filename)
        elif file_type == 'precheck':
            filename = f'{kwargs["Filename"]}.'
            return os.path.join(kwargs["County_Name"], kwargs["Municipality"],
                                str(kwargs["Year"]), filename)

    def create_state_dictionary(self, driver_var):

        results = driver_var.page_source
        self.find_counties(results)

        print(" ==== PREPARING STATE DICTIONARY ==== ")
        for _, county_id in zip(
            trange(len(self.counties.keys()), desc="Counties"), self.counties.keys()
        ):
            self.scrape_municipalities(county_id, driver_var)

        print(" ==== STATE DICTIONARY COMPLETED. DATA WILL BE SCRAPED SHORTLY ==== ")

    def create_timeframe_dict(self, year, split_type=None, start_month=None, idx=None):

        """"
        REFACTOR
        """

        if split_type is None:

            default_date = f'{year}-01-01 00:00:00'
            new_start_date = datetime.strptime(default_date, '%Y-%m-%d %H:%M:%S')

            if idx > 0:
                self.assign_timeframe(idx, year)

            if self.timeframe == "historic":
                # Ensure the start date year changes each year loop iteration
                if self.start_date != new_start_date:
                    self.start_date = new_start_date

                return {1234: [f"01/01/{year}", f"12/31/{year}"]}

            else:
                if idx == 0:

                    start_date_list, stop_date_list = self.set_dates_lists(year, new_start_date)

                    start_month, start_day = start_date_list[1], start_date_list[2].split(" ")[0]
                    stop_month, stop_day, stop_year = (stop_date_list[1], stop_date_list[2], stop_date_list[0])

                    # Start scraping date from the day after the last scraped day
                    return {1234: [f"{start_month}/{start_day}/{year}", f"{stop_month}/{stop_day}/{stop_year}"]}

                else:

                    self.start_date = new_start_date
                    return {1234: [f"01/01/{year}", f"12/31/{year}"]}

        # The yearly results returned too much data. Split the data up into quarters
        elif split_type == 'quarterly':

            return {1: [f"01/01/{year}", f"03/31/{year}"],
                    2: [f"04/01/{year}", f"06/30/{year}"],
                    3: [f"07/01/{year}", f"09/30/{year}"],
                    4: [f"10/01/{year}", f"12/31/{year}"]}

        # The quarterly results returned too much data. Split the data up into months starting with start_month
        elif split_type == 'monthly':

            new_timeframe = {1: [],
                             2: [],
                             3: []}

            for idx, month in enumerate(range(start_month, start_month + 3)):
                last_day = GSMLS.last_day_of_month(month, year)
                month_str = GSMLS.string_month(month)
                new_timeframe[idx + 1].extend([f"{month_str}/01/{year}", f"{month_str}/{last_day}/{year}"])

            return new_timeframe

        elif split_type == 'weekly':

            new_timeframe = {1: [],
                             2: [],
                             3: [],
                             4: []}

            last_day = GSMLS.last_day_of_month(start_month, year)
            month_str = GSMLS.string_month(start_month)

            # Create a timeframe dict using the week as a key and the values are the days in that week
            for week, last_day_of_week in enumerate(range(7, int(last_day) + 1, 7)):

                if week == 4:
                    new_timeframe.setdefault(5, [])

                # Despite the function name, this just right pads single digits with '0'
                # Subtracting 6 days to exclude the last day of the previous week
                start_of_the_week_str = GSMLS.string_month(last_day_of_week - 6)
                last_day_of_week_str = GSMLS.string_month(last_day_of_week)
                new_timeframe[week + 1].extend([f"{month_str}/{start_of_the_week_str}/{year}",
                                                f"{month_str}/{last_day_of_week_str}/{year}"])

            return new_timeframe

    def data_quality_check(self, base_path, file_ending=None, **kwargs):
        """
        REFACTOR
        """

        path_to_file = self.create_filename(base_path=base_path, **kwargs)

        if file_ending is None:

            xls_df = pd.read_excel(path_to_file + ".xls", engine="xlrd")
            tsv_df = GSMLS.read_tsv_safely(
                path_to_file + ".tsv",
                logger=kwargs.get("logger")
            )

            try:
                xls_data_captured = round((len(xls_df) / kwargs["Expected_Data"]) * 100, 2)
                tsv_data_captured = round((len(tsv_df) / kwargs["Expected_Data"]) * 100, 2)
            except ZeroDivisionError:
                xls_data_captured = (len(xls_df) / len(xls_df)) * 100
                tsv_data_captured = (len(tsv_df) / len(tsv_df)) * 100

            if xls_data_captured > tsv_data_captured:
                print(f' ==== XLS FILETYPE CAPTURED {xls_data_captured}% OF DATA FOR {kwargs["Filename"]}==== ')
                self.download_log["File_Type"][-1] = 'xls'
                return xls_df
            elif tsv_data_captured > xls_data_captured:
                print(f' ==== TSV FILETYPE CAPTURED {tsv_data_captured}% OF DATA FOR {kwargs["Filename"]}==== ')
                self.download_log["File_Type"][-1] = 'tsv'
                return tsv_df
            elif tsv_data_captured == xls_data_captured:
                print(f' ==== BOTH FILE TYPES CAPTURED {xls_data_captured}% OF DATA FOR {kwargs["Filename"]}==== ')
                self.download_log["File_Type"][-1] = 'both'
                return xls_df

        elif file_ending == 'xls':
            df = pd.read_excel(path_to_file + ".xls", engine="xlrd")
            print(f' ==== ONLY XLS FILETYPE CAPTURED FOR {kwargs["Filename"]}==== ')
            self.download_log["File_Type"][-1] = 'xls'
            return df
        elif file_ending == 'tsv':
            df = GSMLS.read_tsv_safely(
                path_to_file + ".tsv",
                logger=kwargs.get("logger"))
            print(f' ==== ONLY TSV FILETYPE CAPTURED FOR {kwargs["Filename"]}==== ')
            self.download_log["File_Type"][-1] = 'tsv'
            return df

    @staticmethod
    def detect_encoding(path):

        with open(path, 'rb') as f:
            results = chardet.detect_all(f.read())
            print(f' ==== File: {path}, Encoding Result: {results[0]} ==== ')

        return results[0]['encoding']

    def does_file_already_exist(self, filename=None, aws=False, **kwargs):

        if not aws:
            download_folder = get_filepath("downloads")
            target_path = os.path.join(download_folder, filename)

            return os.path.isfile(target_path)

        else:
            file_key = GSMLS.create_s3_document_path('precheck', **kwargs)
            return GSMLS.s3_key_exists_with_any_extension("amzn-s3-gsmls-datalake", file_key, **kwargs)

    def download_complete(self, **kwargs):

        download_folder = get_filepath("downloads")
        path_to_file = self.create_filename(base_path=download_folder, **kwargs)
        status_dict = {
            'xls_complete': False,
            'tsv_complete': False
        }

        for status, file_end in zip(list(status_dict.keys()), [".xls", ".tsv"]):
            for idx in range(1, 16):
                abspath_ = path_to_file + file_end
                if os.path.exists(abspath_):
                    if status_dict[status] is False:
                        print(abspath_)
                        status_dict[status] = True
                elif idx < 15:
                    time.sleep(0.5)

        return status_dict['xls_complete'], status_dict['tsv_complete']

    @staticmethod
    def download_error(driver_var, logger):

        # Search for the message box div and check if the container is active
        try:
            WebDriverWait(driver_var, 30).until(
                lambda d: d.execute_script("return document.readyState") == "complete"
            )
            # WebDriverWait(driver_var, 5).until(
            #     EC.presence_of_element_located((By.XPATH, "//div[@id='message-box-container']")))
            WebDriverWait(driver_var, 4).until(
                EC.presence_of_element_located(
                    (By.XPATH, "//div[@class='popup_inner']")
                )
            )
            WebDriverWait(driver_var, 4).until(
                EC.visibility_of_element_located(
                    (By.XPATH, "//h2[normalize-space()='Error']")
                )
            )
        except TimeoutException:
            pass

        soup = BeautifulSoup(driver_var.page_source, "html.parser")
        # message_box_active = soup.find('div', {'id': 'message-box-container', 'class': 'active-container'})
        message_box_active = soup.find(
            "div", {"id": "alert_popup", "class": "popup_outer active-container"}
        )

        if message_box_active is not None:
            message_type = message_box_active.find(
                "h2", {"class": "message-title"}
            ).get_text()
            box_message = message_box_active.find("div", {"class": "message"})
            message_text = box_message.get_text()

            if message_type == "Error":
                logger.warning(f"GSMLS Server Error Occurred: {message_text}")

                # Close the message box and close page
                WebDriverWait(driver_var, 30).until(
                    EC.presence_of_element_located((By.XPATH, "//input[@value='Ok']"))
                ).click()
                GSMLS.explicit_page_load("Server Error", driver_var)
                WebDriverWait(driver_var, 30).until(
                    EC.presence_of_element_located((By.XPATH, "//a[@id='closect']"))
                ).click()

                return True

        else:
            return False

    def download_sales_data(self, driver_var, **kwargs):

        GSMLS.explicit_page_load("Results", driver_var, property_type=self.prop_type)
        print(f' ==== DATA FOR {kwargs["Municipality"]} IS AVAILABLE ==== ')
        page_source = driver_var.page_source

        # Check all items to be downloaded
        check_all_results = WebDriverWait(driver_var, 30).until(
            EC.presence_of_element_located((By.ID, "checkall"))
        )
        check_all_results.click()

        # Locate the download button and click
        download_idx = GSMLS.find_link_index("Download", page_source)
        download_results = driver_var.find_element(
            By.XPATH,
            f'//*[@id="sub-navigation-container"]/div/nav[1]/a[{download_idx}]',
        )
        download_results.click()

        GSMLS.explicit_page_load("Download", driver_var)

        # Locate the option to download as a xls file and name it
        results_from_download = self.get_xls_tsv_files(driver_var, **kwargs)

        # driver_var.switch_to.window(kwargs["Main_Window"])
        time.sleep(1)
        close_page = WebDriverWait(driver_var, 30).until(
            EC.presence_of_element_located(
                (By.XPATH, "//*[@id='sub-navigation-container']/div/nav[1]/a[2]")
            )
        )
        close_page.click()

        return results_from_download

    def enrich_raw_data(self, df, meta_dict, **kwargs):

        df = df.astype({"MLSNUM": "string"})

        if self.prop_type == "LND":
            geo_data = pd.DataFrame(
                {
                    "MLSNUM": meta_dict["MLSNUM"],
                    "LATITUDE": meta_dict["LATITUDE"],
                    "LONGITUDE": meta_dict["LONGITUDE"],
                }
            )
        else:
            geo_data = pd.DataFrame(
                {
                    "MLSNUM": meta_dict["MLSNUM"],
                    "LATITUDE": meta_dict["LATITUDE"],
                    "LONGITUDE": meta_dict["LONGITUDE"],
                    "IMAGES": meta_dict["IMAGES"],
                    "HISTORY": meta_dict["HISTORY"]
                }
            )

        merged_df = pd.merge(df, geo_data, on="MLSNUM")
        merged_df["MLS"] = "GSMLS"
        merged_df["QTR"] = kwargs["Qtr"]
        merged_df["CONDITION"] = "Unknown"
        merged_df["PROP_CLASS"] = self.prop_type
        merged_df["PYSPARK_PROCESSED"] = False
        merged_df["SCRAPED_DATE"] = datetime.today().date()
        merged_df["SCRAPED_DATE"] = pd.to_datetime(merged_df["SCRAPED_DATE"])

        return merged_df

    @staticmethod
    def exit_results_page(driver_var):

        page_source = driver_var.page_source
        close_idx = GSMLS.find_link_index("Close", page_source)
        close_button = WebDriverWait(driver_var, 30).until(
            EC.presence_of_element_located(
                (
                    By.XPATH,
                    f'//*[@id="sub-navigation-container"]/div/nav[1]/a[{close_idx}]',
                )
            )
        )
        close_button.click()
        time.sleep(1.5)  # Built-in latency

    @staticmethod
    def explicit_page_load(
        page_name,
        driver_var,
        property_type=None,
        prop_id=None,
        window_id=None,
        mlsnum=None,
    ):

        prop_dict = {
            "RES": "Residential",
            "MUL": "Multi-Family",
            "LND": "Land",
            "RNT": "Rental",
            "TAX": "TAX",
            None: "",
        }

        arg_dict = {
            "Garden State MLS": [
                "//h1[normalize-space()='Garden State MLS Notices']",
                "//div[@id='navigation-container']",
                "//h2[normalize-space()='FIND WHAT YOU NEED']",
            ],
            "Advanced Search": [
                "//header[@class='gsmls_header']//h2[1]",
                "//div[@id='adv-uncheck-all']",
                "//li[normalize-space()='* ® County']",
            ],
            "Pre-Results": [
                "//header[@class='gsmls_header']//h2[1]",
                "//a[normalize-space()='Search']",
                "//li[normalize-space()='* ® County']",
                "//a[normalize-space()='Download']",
            ],
            "Results": [
                f"//h2[normalize-space()='{prop_dict[property_type]} Results']",
                "//div[@id='sub-navigation-container']",
                "//table[@class='df-table sticky sticky-gray']",
                "//a[@class='last show']",
            ],
            "No Results": ["//div[@class='popup_inner']", "//input[@value='OK']"],
            "Download": [
                "//h2[normalize-space()='Download']",
                "//div[@id='sub-navigation-container']",
                "//form[@id='downloadoption']//section[1]//div[1]//div[1]",
            ],
            "Property Report": [
                "//a[normalize-space()='Previous']",
                "//div[@class='report-cell title-color top-title']",
                "//div[@class='side-bar-padding']",
                f"//div[normalize-space()='{mlsnum}']",
            ],
            "Media Page": [# "//*[@id='menu-selectBox']",
                "//*[@id='report-menu']/div[4]/a",
                "//div[@class='imagesReportTitle']",
                f'//*[@id="{prop_id}"]/div/form',
            ],
            "Login": [
                "//div[@class='login-logo']",
                "//input[@id='usernametxt']",
                "//input[@id='passwordtxt']",
            ],
            "Target Tabs": [
                "//li[normalize-space()='* ® County']",
                "//li[normalize-space()='* ® Town']",
                "//li[normalize-space()='* ® Town Code']",
            ],
            "Quicksearch": [
                "//input[@id='qcksrchmlstxt']",
                "//table[@id='search-help-table']",
                "//a[@id='selcontact2']",
            ],
            "Server Error": [
                "//h2[normalize-space()='ERROR']",
                "//a[normalize-space()='HomePage']",
                "//a[@id='closect']",
            ],
            "Client Full": ["//*[@id='report-menu']/div[1]/a",  # Previous button
                            "//*[@id='report-menu']/div[2]/a",  # Next button
                            "//*[@id='selectListing']"],  # Select radio button
            "Property Archive Summary": ["//*[@id='rptheader']", "//*[@id='shortrpt']",
                                         "//*[@id='report-menu-archive']/div[2]/a"]
        }

        if page_name in ["Garden State MLS", "Advanced Search", "Results", "Download", "Property Archive Summary"]:
            # Wait for the page to completely load
            # WebDriverWait(driver_var, 10).until(
            #     lambda d: d.execute_script("return document.readyState") == "complete"
            # )
            # Wait 1
            WebDriverWait(driver_var, 30).until(
                EC.text_to_be_present_in_element(
                    (By.XPATH, arg_dict[page_name][0]), page_name
                )
            )
            # Wait 2
            WebDriverWait(driver_var, 30).until(
                EC.visibility_of_element_located((By.XPATH, arg_dict[page_name][1]))
            )
            if page_name == "Results" and property_type == "TAX":
                # Wait 3
                WebDriverWait(driver_var, 30).until(
                    EC.visibility_of_element_located(
                        (By.XPATH, "//div[@class='result-table map_adjust']")
                    )
                )
            else:
                WebDriverWait(driver_var, 30).until(
                    EC.visibility_of_element_located((By.XPATH, arg_dict[page_name][2]))
                )
            if page_name == "Results":
                # Wait 4
                # Additional check needed for Results page to make sure everything is loaded
                WebDriverWait(driver_var, 30).until(
                    EC.element_to_be_clickable((By.XPATH, arg_dict[page_name][3]))
                )

        elif page_name in ["Login", "Target Tabs"]:
            if page_name == "Target Tabs":
                WebDriverWait(driver_var, 30).until(
                    EC.presence_of_element_located((By.XPATH, arg_dict[page_name][0]))
                )

            for path_var in arg_dict[page_name]:
                WebDriverWait(driver_var, 30).until(
                    EC.visibility_of_element_located((By.XPATH, path_var))
                )

        elif page_name in ["Pre-Results", "Server Error", "Quicksearch", "SIS Results"]:
            for path_var in arg_dict[page_name]:
                WebDriverWait(driver_var, 30).until(
                    EC.visibility_of_element_located((By.XPATH, path_var))
                )

        elif page_name == "No Results":

            WebDriverWait(driver_var, 30).until(
                EC.presence_of_element_located((By.XPATH, arg_dict[page_name][0]))
            )
            WebDriverWait(driver_var, 30).until(
                EC.element_to_be_clickable((By.XPATH, arg_dict[page_name][1]))
            )

        elif page_name in ["Media Page", "Property Report", "Client Full"]:
            assert window_id == driver_var.current_window_handle

            # Wait 2
            try:
                # There are times when the ImageReportTitle Xpath doesn't show up and there no images
                for path_var in arg_dict[page_name]:
                    try:
                        WebDriverWait(driver_var, 30).until(
                        EC.presence_of_element_located((By.XPATH, path_var))
                        )
                    except WebDriverException as e:
                        print(f' ==== WEBDRIVER ERROR OCCURRED FOR {page_name}/XPATH: {path_var} ==== ')
                        print(f'{e}')

            except TimeoutException:
                pass

        elif page_name in ["SIS", "RPR Login", "RPR Main", "SIS Results"]:

            try:
                for key, path_var in arg_dict[page_name].items():
                    WebDriverWait(driver_var, 15).until(
                        EC.visibility_of_element_located((By.XPATH, path_var))
                    )

            except TimeoutException:
                raise TimeoutException(f"Web element for {key} could not be found")

    def find_cities(self, county_id, page_source):
        """

        :param county_id
        :param page_source:
        :return:
        """

        value_pattern = re.compile(r'title="(\d{4,5}?)\s-\s(.*)"')
        soup = BeautifulSoup(page_source, "html.parser")
        target = soup.find("div", {"id": "town1"})
        target_contents = target.find_all("div", {"class": "selection-item"})
        self.municipalities.setdefault(int(county_id), {})

        for i in target_contents:
            # Strips the contents of the target counties (ie: 10 Atlantic ---> [10, Atlantic])
            target_search = value_pattern.search(str(i))
            self.municipalities[int(county_id)][target_search.group(1)] = (
                target_search.group(2)
            )

    def find_counties(self, page_source):
        """

        :param page_source:
        :return:
        """
        attribute_pattern = re.compile(r"(\d{2})\s-\s(\w+)")
        title_pattern = re.compile(r'title="(\d{2,3}?)\s-\s(.*)"')
        soup = BeautifulSoup(page_source, "html.parser")
        target_contents = soup.find_all("label", {"title": attribute_pattern})

        for i in target_contents:
            # Strips the contents of the target counties (ie: 10 Atlantic ---> [10, Atlantic])
            target_search = title_pattern.search(str(i))
            if target_search.group(2) == "Other":
                continue
            self.counties[target_search.group(1)] = target_search.group(2)

    @staticmethod
    def find_link_index(button, page_source):

        soup = BeautifulSoup(page_source, "html.parser")
        nav_menu = soup.find("div", {"id": "sub-navigation-container"})

        for idx, a_link in enumerate(nav_menu.find_all("a")):
            text = a_link.get_text().strip()
            if text == button:
                return idx + 1

    @staticmethod
    def first_media_link(bs4_obj, soldlistings):
        """
        Find the first client_full link in the searches to scrape the hi res images and metadata
        :param bs4_obj:
        :param soldlistings:
        :return:
        """

        for idx, item in enumerate(bs4_obj):

            try:
                prop_id = item.find("td", {"class": "item-number"})["data-seq"]
                return prop_id, idx + 1

            except AttributeError:
                soldlistings["IMAGES"].append("None")
                continue

        return None, None

    def format_data_for_kafka(self, driver_var, **kwargs):

        sold_listings_dictionary = {
            "MLSNUM": [],
            "LATITUDE": [],
            "LONGITUDE": [],
            "IMAGES": [],
            "DOCUMENTS": [],
            "HISTORY": []
        }

        kwargs['open_windows'] = {
            "Main Window": None,
            "Client Full": None,
            "Media Page": None,
            "Property Archive": None
        }

        year = kwargs["Year"],
        municipality = kwargs["Municipality"]
        logger = kwargs["logger"]

        if self.prop_type != "TAX":
            # Use a checkpoint to make sure page is loaded
            GSMLS.explicit_page_load("Results", driver_var, property_type=self.prop_type)

            # Step 1: Acquire the page source and find the main table holding the property information
            page_source = driver_var.page_source
            latlong_pattern = re.compile(r"navigate\((.*),(.*)\)")
            soup = BeautifulSoup(page_source, "html.parser")
            first_table = soup.find("table", {"class": "df-table sticky sticky-gray"})
            main_table = first_table.find("tbody")
            sold_listings = main_table.find_all("tr")
            prop_id, first_media_idx = GSMLS.first_media_link(
                sold_listings, sold_listings_dictionary
            )

            kwargs['open_windows']['Main Window'] = main_window = driver_var.current_window_handle

            # Step 2: Scrape the links for all high resolution images associated with each property
            print(' ==== SCRAPPING IMAGE AND PDF DATA ==== ')
            if type(first_media_idx) is int:
                try:
                    self.scrape_all_data(
                        sold_listings_dictionary, driver_var, first_media_idx, prop_id, **kwargs
                    )
                    # Step 3: Switch to main property table window after scraping images
                    driver_var.switch_to.window(main_window)
                except TimeoutException:
                    # Visibility of the 'imagesReportTitle' wasn't found. How do I fix this?
                    logger.warning(
                        f"The image urls for {municipality} in {year} were not scraped"
                    )
                    pass

            # Step 4: Loop through all rows of the table to get target information
            # We do not include the last index because it will result in an error
            for result in sold_listings:

                sold_listings_dictionary["MLSNUM"].append(
                    result.find("td", {"class": "mlnum"}).a.get_text().strip()
                )
                address = result.find("td", {"class": "address"}).find_all("a")[-1]
                latlong = latlong_pattern.search(str(address))
                sold_listings_dictionary["LATITUDE"].append(latlong.group(1))
                sold_listings_dictionary["LONGITUDE"].append(latlong.group(2))

        # print(sold_listings_dictionary)
        return sold_listings_dictionary

    def generate_level_sets(self):

        # db = 'gsmls_event_log_new'
        db = 'backfill_event_log'

        query = f"""
            SELECT * FROM {db}
            WHERE id IN (
            SELECT id FROM {db}
            WHERE id BETWEEN (
                SELECT MAX(id) FROM {db}
                WHERE municipality = '{self.last_scraped_muni}'
                AND county = {self.last_scraped_county}
                AND split_type = 'quarterly')
                AND
                (SELECT MAX(id) FROM {db}
                WHERE municipality = '{self.last_scraped_muni}')
        )
        """

        table = pd.read_sql_query(query, con=self.engine)

        for level_type in self.level_set.keys():

            sub_table = table[table['split_type'] == level_type]
            if not sub_table.empty:
                self.level_set[level_type] += sub_table['split_index'].max()

    def generate_years(self):

        if self.timeframe != "current_max":
            return range(datetime.now().year, 1994, -1)
        else:
            return [datetime.now().year]

    def get_latest_production_date(self):

        query = f"""SELECT MAX(date_produced) FROM backfill_event_log
                    WHERE timeframe = 'current'
                    AND property_type = '{self.prop_type}';"""

        db = pd.read_sql_query(query, self.engine)

        return db['max'].values[0]

    def get_xls_tsv_files(self, driver_var, **kwargs):

        excel_file_output = WebDriverWait(driver_var, 30).until(
            EC.presence_of_element_located((By.ID, "downloadfiletype3")))
        tsv_file_output = WebDriverWait(driver_var, 30).until(
            EC.presence_of_element_located((By.ID, "downloadfiletype2")))
        temp_filename = self.create_filename(**kwargs)

        for idx, input_type in enumerate([excel_file_output, tsv_file_output]):
            input_type.click()

            if idx == 0:
                true_filename = temp_filename + ".xls"
                filename_input = driver_var.find_element(By.ID, "filename")
                filename_input.click()
                AC(driver_var).key_down(Keys.CONTROL).send_keys("A").key_up(
                    Keys.CONTROL
                ).send_keys(true_filename).perform()
                input_type.click()  # Clicking the radio button again corrects the .xls file ending
            else:
                true_filename = temp_filename + ".tsv"

            time.sleep(0.5)

            # Request the download and close the page
            download_button = WebDriverWait(driver_var, 30).until(
                EC.presence_of_element_located(
                    (By.XPATH, "//a[normalize-space()='Download']")
                )
            )
            if self.does_file_already_exist(true_filename) is not True:
                download_button.click()
                error_result = GSMLS.download_error(driver_var, kwargs["logger"])
            else:
                error_result = False

            if error_result is True:
                return "Server Error"

        return temp_filename

    def input_download_log_data(self, split_type=None, split_index=None, results_found=None, **kwargs):

        self.download_log["Year_"].append(kwargs["Year"])
        self.download_log["Quarter"].append(kwargs["Qtr"])
        self.download_log["County"].append(kwargs["County"])
        self.download_log["Municipality"].append(kwargs["Municipality"])
        self.download_log["Initiated"].append("Yes")
        self.download_log["Finished"].append("No")
        self.download_log["Rows_Produced"].append(0)
        self.download_log["Start_Date"].append(self.start_date.date())
        self.download_log["Date_Produced"].append(datetime.now().date())
        self.download_log["Property_Type"].append(self.prop_type)
        self.download_log["Timeframe"].append(self.timeframe)
        self.download_log["Split_Type"].append(split_type)
        self.download_log["Split_Index"].append(split_index)
        self.download_log["Expected_Data"].append(0)
        self.download_log["File_Type"].append(None)
        self.download_log["Data_Lake_Storage"].append("No")
        if results_found is not None:
            self.download_log["Results_Found"].append("Yes")

    @staticmethod
    def kill_logger(logger_var, file_handler, console_handler):

        logger_var.removeHandler(file_handler)
        logger_var.removeHandler(console_handler)
        logging.shutdown()

    @staticmethod
    def last_day_of_month(month, year):

        target = calendar.month(year, month)
        # Isolate the last week of the month, then the last day of that week
        return target.split("\n")[-2].split(" ")[-1]

    def load_metadata(self, first_run=None):
        """
        REFACTOR
        """

        # db = 'gsmls_event_log_new'
        db = 'backfill_event_log'

        query = f"""
                SELECT * FROM {db}
                WHERE property_type = '{self.prop_type}'
                ORDER BY id DESC
                LIMIT 1;
                """

        metadata = pd.read_sql_query(query, self.engine)
        last_row = metadata.shape[0] - 1

        # If metadata.empty is True, start_date should be set in self.create_timeframe_dict() of the main function
        if not metadata.empty:

            last_start_date, last_date_scraped = self.set_metadata(metadata, last_row)

            if first_run is not None:
                self.set_start_date(last_start_date, last_date_scraped)

            else:
                # In the event of a complete program shutdown, the class will initiate a new
                # run and create a start date greater than today. This will use the previous start
                # date if that occurs
                self.start_date = metadata.loc[last_row, "start_date"]
                # self.start_date = metadata.loc[last_row, "date_produced"] + timedelta(days=1) Used for debugging

            assert datetime.now(tz=timezone("America/New_York")) > self.true_date(), \
                " ==== START DATE IS GREATER THAN TODAYS DATE. NO NEW DATA TO SCRAPE ==== "
            self.update_metadata()  # If all data was scraped from previous timeframe, update the metadata

    @staticmethod
    def locate_image_client_full_window(driver_var, link_var):

        # Step 1: Find the respective media link on the results page and open it
        current_windows = driver_var.window_handles
        media_link = WebDriverWait(driver_var, 30).until(
            EC.presence_of_element_located((By.XPATH,
                                            f'//*[@id="searchResult"]/main/div[1]/table/tbody/tr[{link_var}]/td[3]/a',)))
        media_link.click()
        media_window = [window for window in driver_var.window_handles if window not in current_windows][-1]

        # Step 2: Switch to new media links window
        driver_var.switch_to.window(media_window)

        return media_window

    @staticmethod
    def login(driver_var):
        """

        :param website:
        :param driver_var:
        :return:
        """

        try:
            username = os.getenv("GSMLS_USER")
            pw = os.getenv("GSMLS_PASSWORD")

            if username is None or pw is None:
                raise ValueError
        except ValueError:
            print(" ==== LOGIN ERROR: GSMLS USER INFO NOT SUPPLIED TO DOCKER CONTAINER ==== ")
            print(" ==== LOADING INTERNAL ENVIRONMENT VARIABLES DOCUMENT ==== ")
            load_dotenv(get_filepath("env"))
            username = os.getenv("GSMLS_USER")
            pw = os.getenv("GSMLS_PASSWORD")

        GSMLS.explicit_page_load("Login", driver_var)

        gsmls_id = driver_var.find_element(By.ID, "usernametxt")
        gsmls_id.click()
        gsmls_id.send_keys(username)
        password = driver_var.find_element(By.ID, "passwordtxt")
        password.click()
        password.send_keys(pw)
        login_button = driver_var.find_element(By.ID, "login-btn")
        login_button.click()
        time.sleep(1.5)  # Built-in latency
        page_results = driver_var.page_source
        soup = BeautifulSoup(page_results, "html.parser")

        # Check if there's a duplicate session running. If so, terminate it
        duplicate = soup.find(
            "input",
            {
                "class": "gs-btn-submit-sh gs-btn-submit-two tertiary-color ps-tertiary-color fs14 popup_button_0"
            },
        )
        if isinstance(duplicate, bs4.element.Tag):
            terminate_duplicate_session = WebDriverWait(driver_var, 30).until(
                EC.presence_of_element_located(
                    (By.XPATH, '//*[@id="alert_popup"]/div/div[2]/input[1]')
                )
            )
            terminate_duplicate_session.click()

        time.sleep(1)
        page_results = driver_var.page_source
        soup = BeautifulSoup(page_results, "html.parser")
        notice_msg = soup.find("div", {"id": "notice-box"})

        # Check if there's a GSMLS popup notice. If so, close the message
        if isinstance(notice_msg, bs4.element.Tag):
            try:
                ok_button = WebDriverWait(driver_var, 30).until(
                    EC.presence_of_element_located((By.XPATH, "//input[@value='OK']"))
                )
                ok_button.click()
            except TimeoutException:
                pass

    @staticmethod
    def login_load_main_page(driver_var, **kwargs):
        GSMLS.login(driver_var)
        GSMLS.explicit_page_load("Garden State MLS", driver_var)
        print(f' ==== CURRENT WINDOW ID: {driver_var.current_window_handle} ==== ')
        kwargs["Main_Window"] = driver_var.current_window_handle
        kwargs['logger'].info('==== LOGIN SUCCESSFUL ====')

    @staticmethod
    def no_results(driver_var):

        GSMLS.explicit_page_load("No Results", driver_var)
        no_results_found = WebDriverWait(driver_var, 30).until(
            EC.element_to_be_clickable((By.XPATH, "//input[@value='OK']"))
        )
        no_results_found.click()

    def page_criteria(self, driver_var):

        # Locate and click the Status tab
        x_path = '//*[@id="advance-search-fields"]/li[2]'
        status_tab = WebDriverWait(driver_var, 30).until(
            EC.presence_of_element_located((By.XPATH, x_path))
        )
        status_tab.click()
        time.sleep(1)

        uncheck_all = driver_var.find_element(By.ID, "adv-uncheck-all")
        uncheck_all.click()  # Step 2: Uncheck unwanted statuses

        if self.timeframe == "historic":
            # Click the radio symbols which return historic data
            target_status = {
                "RES": ["SD", "WD", "XD"],
                "MUL": ["SD", "WD", "XD"],
                "LND": ["SD", "WD", "XD"],
                "RNT": ["RD", "WD", "XD"],
            }

        elif self.timeframe == "mixed":
            # Click the radio symbols which return historic data
            target_status = {
                "RES": ["S", "W", "X", "SD", "WD", "XD"],
                "MUL": ["S", "W", "X", "SD", "WD", "XD"],
                "LND": ["S", "W", "X", "SD", "WD", "XD"],
                "RNT": ["R", "W", "X", "RD", "WD", "XD"],
            }

        elif self.timeframe == "current":
            # Click the radio symbols which return historic data
            target_status = {
                "RES": ["S", "W", "X"],
                "MUL": ["S", "W", "X"],
                "LND": ["S", "W", "X"],
                "RNT": ["R", "W", "X"],
            }

        for target in target_status[self.prop_type]:
            status = driver_var.find_element(By.ID, target)
            status.click()  # Step 3: Check the sold status

    @staticmethod
    def page_search(search_type: int, page_results, driver_var):
        """
        Click the quick search menu to start scraping the sales data
        :param search_type:
        :param page_results:
        :param driver_var:
        :return:
        """

        # Click the Search tab
        soup = BeautifulSoup(page_results, "html.parser")
        target = soup.find("li", {"class": "nav-header", "id": "2"})
        submenu_id = target.find("a", {"href": "#", "class": "has-submenu"})["id"]
        main_search = WebDriverWait(driver_var, 30).until(
            EC.presence_of_element_located((By.ID, submenu_id))
        )
        main_search.click()

        # Click the Advanced Search sub-menu
        quicksearch_menu = target.find("li", {"id": f"2_{search_type}"})
        quicksearch_menu_id = quicksearch_menu.find(
            "a", {"href": "#", "class": "disabled has-submenu"}
        )["id"]
        extended_search_menu = WebDriverWait(driver_var, 30).until(
            EC.presence_of_element_located((By.ID, quicksearch_menu_id))
        )
        extended_search_menu.click()

        # Click the XPY option which allows the access of RES, MUL and LND sales data
        xpy_search = WebDriverWait(driver_var, 30).until(
            EC.presence_of_element_located((By.ID, f"2_{search_type}_1"))
        )
        xpy_search.click()

    def publish_data_2kafka(self, soldlistings: dict, **kwargs):

        topic_dict = {
            "RES": "res_properties",
            "MUL": "mul_properties",
            "LND": "lnd_properties",
            "RNT": "rnt_properties",
            "TAX": "tax_properties_new",
        }

        if kwargs.get("Topic", None) is None:
            kwargs["Topic"] = topic_dict[self.prop_type]

        base_path = get_filepath("downloads")
        xls_complete, tsv_complete = self.download_complete(**kwargs)

        if xls_complete is True and tsv_complete is True:
            sold_df = self.data_quality_check(base_path=base_path, **kwargs)
        elif tsv_complete is True:
            sold_df = self.data_quality_check(base_path=base_path, file_ending='tsv', **kwargs)
        elif xls_complete is True:
            sold_df = self.data_quality_check(base_path=base_path, file_ending='xls', **kwargs)

        print(f' ==== SIZE OF DF AFTER LOADING: {len(sold_df)}')
        sold_df.columns = sold_df.columns.str.upper()

        # Merge the Latitude and Longitude data from the image df to the sold listings df
        if self.prop_type in ["RES", "MUL", "LND", "RNT"]:
            sold_df = self.return_target_columns(sold_df)
            raw_data = self.enrich_raw_data(sold_df, soldlistings, **kwargs)
            print(f' ==== SIZE OF DF AFTER DATA ENRICHMENT: {len(sold_df)}')

        elif self.prop_type == "TAX":
            raw_data = sold_df

        # Send to Kafka
        final_df = raw_data.to_json(orient="split", date_format="iso")

        try:
            result = kwargs["data-producer"].send(
                topic_dict[self.prop_type],
                key=kwargs["Filename"],
                value=final_df,
            )
            result_metadata = result.get(timeout=10)

        except KafkaTimeoutError as kte:
            kwargs["logger"].warning(
                f"Kafka Producer Error: {kwargs['Filename']} was not produced to {topic_dict[self.prop_type]}"
            )
            kwargs["logger"].warning(f"{kte}")
            kwargs["logger"].info(f"Re-attempting to send {kwargs['Filename']}")
            self.publish_data_2kafka(soldlistings, **kwargs)
            self.store_raw_data(**kwargs)

        except MessageSizeTooLargeError:

            # Reduce the size of the raw dataframe and send to Kafka in chunks
            GSMLS.reduce_df_size(raw_data, 500, **kwargs)
            self.rows_counted[self.prop_type] += len(sold_df)
            self.download_log["Rows_Produced"][-1] = len(sold_df)
            self.download_log["Date_Produced"][-1] = str(datetime.now().date())
            self.store_raw_data(soldlistings, **kwargs)

        else:
            kwargs["logger"].info(
                f'{kwargs["Filename"]} was produced to "{result_metadata.topic}" in "Partition '
                f'{result_metadata.partition}" on "Offset {result_metadata.offset}"'
            )
            self.rows_counted[self.prop_type] += len(sold_df)
            self.download_log["Rows_Produced"][-1] = len(sold_df)
            self.download_log["Date_Produced"][-1] = str(datetime.now().date())
            self.store_raw_data(soldlistings, **kwargs)

    def quarterly_sales_res(self, driver_var, **kwargs):
        """
        Method that downloads all the sold homes for each city after each quarter.
        This will help me build a database for all previously
        sold homes to run analysis. Save the name of the file with the city name, the county, quarter, year.
        This initial dataframe will be dirty and have unnecessary information.
        Will be saved to Selenium Temp folder to be cleaned for future use by other methods.

        Will cause ElementClickIntercepted errors if not run on full screen

        :param driver_var:
        :param kwargs:
        :return:
        """

        logger = kwargs["logger"]
        date_range = kwargs["Dates"]

        # Click the property type in the dropdown menu
        self.click_property_type(driver_var)

        # Set the page criteria
        try:
            self.page_criteria(driver_var)
        except selenium.common.exceptions.ElementNotInteractableException:
            # The TAX property type doesn't have an uncheck all option or set page criteria
            pass

        # Set the dates
        self.set_dates(date_range, driver_var)
        # If this is rent the property styles
        if self.prop_type == "RNT":
            GSMLS.res_property_styles(driver_var)

        with tqdm(total=len(self.municipalities.keys()), desc="Counties", colour="yellow") as counties_bar:
            for county, municipality in self.value_generator('county', counties_bar):

                assert datetime.now(tz=kwargs["time_zone"]) < kwargs["cutoff_time"], \
                    "Program cutoff time reached. Saving progress and ending"

                self.click_target_tab("County", driver_var)
                GSMLS.set_county(2, county, driver_var)  # Set the county
                print(f' ==== COUNTY SET: {self.counties[str(county)]} ==== ')
                kwargs["County"] = county
                kwargs["County_Name"] = self.counties[str(county)]
                self.click_target_tab("Town", driver_var)

                # The municipality variable is actually a dictionary with key-value pairs od city_id and city_name
                with tqdm(total=len(municipality.keys()), desc="Municipalities", colour="green", position=1, ) as muni_bar:
                    for city_id, city_name in self.value_generator("municipality", muni_bar, values=municipality):

                        assert datetime.now(tz=kwargs["time_zone"]) < kwargs["cutoff_time"], \
                            "Program cutoff time reached. Saving progress and ending"

                        GSMLS.set_city(2, city_id, driver_var)  # Set the city
                        kwargs["Municipality"] = city_name
                        kwargs["Municipality_ID"] = city_id
                        print(f' ==== MUNICIPALITY SET: {city_name} ==== ')
                        GSMLS.explicit_page_load("Pre-Results", driver_var)
                        zero_results, too_many_results = GSMLS.show_results(driver_var)

                        if zero_results is True:
                            # No results found
                            # Input attributes into event log dictionary
                            self.input_download_log_data(**kwargs)
                            self.zero_results_found(muni_bar, driver_var, **kwargs)

                        elif too_many_results is True:
                            # Too many results were found, split the search dates
                            kwargs['split_data'] = True
                            self.too_many_results_found(muni_bar, driver_var, **kwargs)

                        else:
                            # Results were found
                            # Sales file will be requested and additional data will be added
                            # and formatted before being produced to Apache Kafka
                            kwargs['split_data'] = False
                            self.input_download_log_data(**kwargs)
                            self.results_found(driver_var, update_bar=muni_bar, **kwargs)

                self.click_target_tab("County", driver_var)
                GSMLS.set_county(2, county, driver_var)  # Set the county
                counties_bar.update(1)
                self.save_metadata()
                kwargs["data-producer"].flush()

    @staticmethod
    def read_tsv_safely(path, logger=None):
        """
        Read a TSV file using progressively more tolerant parsing options.

        Handles:
        - Incorrect encoding detection
        - Non-ASCII characters in mostly ASCII files
        - Malformed rows
        - Rows with too many or too few tab-separated fields
        - Broken or unmatched quotes
        """

        detected_encoding = GSMLS.detect_encoding(path)
        candidate_encodings = [
            detected_encoding,
            "utf-8-sig",
            "utf-8",
            "cp1252",
            "latin1",
        ]

        # Preserve order while removing None/duplicates.
        candidate_encodings = list(dict.fromkeys(
            encoding for encoding in candidate_encodings if encoding
        ))

        last_exception = None

        def log_warning(message):
            if logger is not None:
                logger.warning(message)

        def get_expected_field_count(encoding_type):
            with open(path, "r", encoding=encoding_type, errors="replace", newline="") as file_obj:
                header_line = file_obj.readline().rstrip("\n\r")
            return len(header_line.split("\t"))

        def skip_bad_line(expected_field_count):
            def handler(bad_line):
                actual_field_count = len(bad_line)

                log_warning(
                    f"Skipping bad TSV line in {path}. "
                    f"Expected {expected_field_count} fields, saw {actual_field_count}. "
                    f"Line preview: {bad_line[:10]}"
                )

                return None

            return handler

        for encoding_type in candidate_encodings:
            try:
                return pd.read_table(
                    path,
                    encoding=encoding_type,
                    dtype=str,
                )

            except (UnicodeDecodeError, ParserError) as exc:
                last_exception = exc
                log_warning(
                    f"Standard TSV read failed for {path} using {encoding_type}: {exc}"
                )

            try:
                return pd.read_table(
                    path,
                    encoding=encoding_type,
                    encoding_errors="replace",
                    engine="python",
                    on_bad_lines="warn",
                    dtype=str,
                )

            except (UnicodeDecodeError, ParserError) as exc:
                last_exception = exc
                log_warning(
                    f"Python-engine TSV read failed for {path} using {encoding_type}: {exc}"
                )

            try:
                return pd.read_table(
                    path,
                    encoding=encoding_type,
                    encoding_errors="replace",
                    engine="python",
                    on_bad_lines="warn",
                    quoting=csv.QUOTE_NONE,
                    dtype=str,
                )

            except (UnicodeDecodeError, ParserError) as exc:
                last_exception = exc
                log_warning(
                    f"Python-engine TSV read with quoting disabled failed for "
                    f"{path} using {encoding_type}: {exc}"
                )

            try:
                expected_field_count = get_expected_field_count(encoding_type)
                return pd.read_table(
                    path,
                    encoding=encoding_type,
                    encoding_errors="replace",
                    engine="python",
                    on_bad_lines=skip_bad_line(expected_field_count),
                    quoting=csv.QUOTE_NONE,
                    dtype=str,
                )

            except (UnicodeDecodeError, ParserError) as exc:
                last_exception = exc
                log_warning(
                    f"Bad-line-skipping TSV read failed for {path} using {encoding_type}: {exc}"
                )

        try:
            expected_field_count = get_expected_field_count("latin1")
            return pd.read_table(
                path,
                encoding="latin1",
                encoding_errors="replace",
                engine="python",
                on_bad_lines=skip_bad_line(expected_field_count),
                quoting=csv.QUOTE_NONE,
                dtype=str,
            )
        except Exception as exc:
            log_warning(f"Unable to read TSV file {path}: {exc}")
            raise last_exception or exc

    @staticmethod
    def reduce_df_size(df_var, step: int, **kwargs):

        for idx, i in enumerate(range(0, len(df_var), step)):
            slice_df = df_var[i: i + step]

            prepared_df = slice_df.to_json(orient="split", date_format="iso")
            try:
                results = kwargs["data-producer"].send(kwargs["Topic"], value=prepared_df)
                result_metadata = results.get(timeout=10)
                kwargs["logger"].info(
                    f'Block {idx} of {kwargs["Filename"]} was produced to "{result_metadata.topic}" '
                    f'in "Partition {result_metadata.partition}" on "Offset {result_metadata.offset}"'
                )
            except MessageSizeTooLargeError:
                GSMLS.reduce_df_size(df_var, step // 5, **kwargs)

            except KafkaTimeoutError:
                kwargs["logger"].warning(
                    f"Property data for {kwargs['Filename']} has not been "
                    f"produced to {result_metadata.topic} in Kafka"
                )

    @staticmethod
    def res_property_styles(driver_var):
        """

        :param driver_var:
        :return:
        """

        # Locate and click the County tab
        x_path = '//*[@id="advance-search-fields"]/li[11]'
        property_tab = WebDriverWait(driver_var, 30).until(
            EC.presence_of_element_located((By.XPATH, x_path))
        )
        property_tab.click()

        for type_ in [
            "1Story",
            "1.5Story",
            "HalfDupl",
            "2Stories",
            "3+Story",
            "Apartmt",
            "Apartmnt",
            "Basement",
            "Condo",
            "Duplex",
            "FirstFlr",
            "FourPlex",
            "HighRise",
            "MultiFlr",
            "OneFloor",
            "TwnEndUn",
            "TwnIntUn",
            "Triplex",
        ]:
            WebDriverWait(driver_var, 30).until(
                EC.presence_of_element_located((By.ID, type_))
            ).click()

    def results_found(self, driver_var, results_type=1, update_bar=None, **kwargs):

        self.download_log["Results_Found"].append("Yes")

        filename = self.download_sales_data(driver_var, **kwargs)
        kwargs["Filename"] = filename
        GSMLS.explicit_page_load("Results", driver_var, property_type=self.prop_type)
        does_file_exist = self.does_file_already_exist(aws=True, **kwargs)

        # Do not try to publish any data to Kafka if there was a server error during the search
        # No data was returned
        if filename != "Server Error" and does_file_exist is not True:
            # Scrape the mlsnum, lat/long and image data to merge into Kafka data
            additional_info = self.format_data_for_kafka(driver_var, **kwargs)
            kwargs["Expected_Data"] = expected_data = len(additional_info["MLSNUM"])
            self.publish_data_2kafka(additional_info, **kwargs)
            self.download_log["Expected_Data"][-1] = expected_data

        elif does_file_exist is True:
            print(" ==== RAW DATA EXISTS IN AWS S3. WILL NOT PUBLISH DATA TO KAFKA ==== ")

        elif filename == "Server Error":
            print(" ==== SERVER ERROR. COULD NOT PUBLISH DATA TO KAFKA ==== ")

        GSMLS.exit_results_page(driver_var)
        self.download_log["Finished"][-1] = "Yes"

        # Results were regularly found on first search and results totaling rows or less
        if results_type == 1:
            update_bar.update(1)
            self.click_target_tab("Town", driver_var)
            GSMLS.set_city(2, kwargs["Municipality_ID"], driver_var)

    def return_target_columns(self, df):

        if self.prop_type == "RES":

            columns = [
                "MLSNUM",
                "STATUS_SHORT",
                "STREETNUMDISPLAY",
                "STREETNAME",
                "TOWN",
                "COUNTY",
                "ZIPCODE",
                "TOWNCODE",
                "COUNTYCODE",
                "BLOCKID",
                "LOTID",
                "TAXID",
                "DAYSONMARKET",
                "ORIGLISTPRICE",
                "LISTPRICE",
                "SALESPRICE",
                "SP/LP%",
                "LOANTERMS_SHORT",
                "ROOMS",
                "BEDS",
                "BATHSFULLTOTAL",
                "BATHSHALFTOTAL",
                "BATHSTOTAL",
                "SQFTAPPROX",
                "ACRES",
                "LOTSIZE",
                "ASSESSAMOUNTBLDG",
                "ASSESSAMOUNTLAND",
                "ASSESSTOTAL",
                "SUBPROPTYPE",
                "STYLEPRIMARY_SHORT",
                "STYLE_SHORT",
                "SUBDIVISION",
                "TAXAMOUNT",
                "TAXRATE",
                "TAXYEAR",
                "YEARBUILT",
                "LISTDATE",
                "PENDINGDATE",
                "ANTICCLOSEDDATE",
                "CLOSEDDATE",
                "EXPIREDATE",
                "WITHDRAWNDATE",
                "OWNERSHIP_SHORT",
                "EASEMENT_SHORT",
                "PARKNBRAVAIL",
                "DRIVEWAYDESC_SHORT",
                "GARAGECAP",
                "HEATSRC_SHORT",
                "HEATSYSTEM_SHORT",
                "COOLSYSTEM_SHORT",
                "WATER_SHORT",
                "UTILITIES_SHORT",
                "EXTERIOR_SHORT",
                "FIREPLACES",
                "FLOORS_SHORT",
                "POOL_SHORT",
                "ROOF_SHORT",
                "SEWER_SHORT",
                "SIDING_SHORT",
                "BASEMENT_SHORT",
                "BASEDESC_SHORT",
                "FLOODZONE",
                "ZONING",
                "APPFEE",
                "ASSOCFEE",
                "COMPBUY",
                "COMPSELL",
                "COMPTRANS",
                "LISTTYPE_SHORT",
                "OFFICELIST",
                "OFFICESELL",
                "OFFICESELLNAME",
                "AGENTSELLNAME",
                "OWNERNAME",
                "AGENTLIST",
                "AGENTSELL",
                "REMARKSAGENT",
                "REMARKSPUBLIC",
                "SHOWSPECIAL",
                "BUSRELATION_SHORT",
            ]

            return df[columns]

        elif self.prop_type == "MUL":

            columns = [
                "MLSNUM",
                "STATUS_SHORT",
                "STREETNUMDISPLAY",
                "STREETNAME",
                "TOWN",
                "COUNTY",
                "ZIPCODE",
                "TOWNCODE",
                "COUNTYCODE",
                "BLOCKID",
                "LOTID",
                "TAXID",
                "DAYSONMARKET",
                "ORIGLISTPRICE",
                "LISTPRICE",
                "SALESPRICE",
                "SP/LP%",
                "LOANTERMS_SHORT",
                "NUMUNITS",
                "ROOMS",
                "BEDS",
                "BATHSFULLTOTAL",
                "BATHSHALFTOTAL",
                "BATHSTOTAL",
                "SQFTBLDG",
                "ACRES",
                "LOTSIZE",
                "ASSESSAMOUNTBLDG",
                "ASSESSAMOUNTLAND",
                "ASSESSTOTAL",
                "UNITSTYLE_SHORT",
                "SUBDIVISION",
                "TAXAMOUNT",
                "TAXRATE",
                "TAXYEAR",
                "YEARBUILT",
                "INCOMEGROSSOPERATING",
                "EXPENSEOPERATING",
                "INCOMENETOPERATING",
                "EXPENSESINCLUDE_SHORT",
                "UNIT1BEDS",
                "UNIT1BATHS",
                "UNIT1ROOMS",
                "UNIT1OWNERTENANTPAYS_SHORT",
                "UNIT2BEDS",
                "UNIT2BATHS",
                "UNIT2ROOMS",
                "UNIT2OWNERTENANTPAYS_SHORT",
                "UNIT3BEDS",
                "UNIT3BATHS",
                "UNIT3ROOMS",
                "UNIT3OWNERTENANTPAYS_SHORT",
                "UNIT4BEDS",
                "UNIT4BATHS",
                "UNIT4ROOMS",
                "UNIT4OWNERTENANTPAYS_SHORT",
                "LISTDATE",
                "PENDINGDATE",
                "ANTICCLOSEDDATE",
                "CLOSEDDATE",
                "EXPIREDATE",
                "WITHDRAWNDATE",
                "EASEMENT_SHORT",
                "PARKNBRAVAIL",
                "DRIVEWAYDESC_SHORT",
                "GARAGECAP",
                "HEATSRC_SHORT",
                "HEATSYSTEM_SHORT",
                "COOLSYSTEM_SHORT",
                "WATER_SHORT",
                "UTILITIES_SHORT",
                "EXTERIOR_SHORT",
                "ROOF_SHORT",
                "SEWER_SHORT",
                "SIDING_SHORT",
                "BASEMENT_SHORT",
                "BASEDESC_SHORT",
                "FLOODZONE",
                "ZONING",
                "COMPBUY",
                "COMPSELL",
                "COMPTRANS",
                "LISTTYPE_SHORT",
                "OFFICELIST",
                "OFFICESELL",
                "OFFICESELLNAME",
                "AGENTSELLNAME",
                "OWNERNAME",
                "AGENTLIST",
                "AGENTSELL",
                "REMARKSAGENT",
                "REMARKSPUBLIC",
                "SHOWSPECIAL",
                "BUSRELATION_SHORT",
            ]

            return df[columns]

        elif self.prop_type == "LND":

            columns = [
                "MLSNUM",
                "STATUS_SHORT",
                "STREETNUMDISPLAY",
                "STREETNAME",
                "TOWN",
                "COUNTY",
                "ZIPCODE",
                "TOWNCODE",
                "COUNTYCODE",
                "BLOCKID",
                "LOTID",
                "TAXID",
                "DAYSONMARKET",
                "ORIGLISTPRICE",
                "LISTPRICE",
                "SALESPRICE",
                "SP/LP%",
                "LOANTERMS",
                "NUMLOTS",
                "ACRES",
                "LOTSIZE",
                "ASSESSAMOUNTBLDG",
                "ASSESSAMOUNTLAND",
                "ASSESSTOTAL",
                "SUBDIVISION",
                "TAXAMOUNT",
                "TAXRATE",
                "TAXYEAR",
                "LISTDATE",
                "PENDINGDATE",
                "ANTICCLOSEDDATE",
                "CLOSEDDATE",
                "EXPIREDATE",
                "WITHDRAWNDATE",
                "FLOODZONE",
                "ZONINGDESC_SHORT",
                "BUILDINGSINCLUDED_SHORT",
                "CURRENTUSE_SHORT",
                "DEVRESTRICT_SHORT",
                "DEVSTATUS_SHORT",
                "EASEMENT_SHORT",
                "IMPROVEMENTS_SHORT",
                "LOTDESC_SHORT",
                "PERCTEST_SHORT",
                "ROADFRONTDESC_SHORT",
                "ROADSURFACEDESC_SHORT",
                "SERVICES_SHORT",
                "SEWERINFO_SHORT",
                "SITEPARTICULARS_SHORT",
                "SOILTYPE_SHORT",
                "TOPOGRAPHY_SHORT",
                "WATERINFO_SHORT",
                "COMPBUY",
                "COMPSELL",
                "COMPTRANS",
                "LISTTYPE_SHORT",
                "OFFICELIST",
                "OFFICESELL",
                "OFFICESELLNAME",
                "AGENTSELLNAME",
                "OWNERNAME",
                "AGENTLIST",
                "AGENTSELL",
                "REMARKSAGENT",
                "REMARKSPUBLIC",
                "SHOWSPECIAL",
                "BUSRELATION_SHORT",
            ]

            return df[columns]

        elif self.prop_type == "RNT":

            columns = [
                "MLSNUM",
                "STATUS_SHORT",
                "STREETNUMDISPLAY",
                "STREETNAME",
                "TOWN",
                "COUNTY",
                "ZIPCODE",
                "TOWNCODE",
                "COUNTYCODE",
                "BLOCKID",
                "LOTID",
                "TAXID",
                "DAYSONMARKET",
                "RENTPRICEORIG",
                "LP",
                "RENTMONTHPERLSE",
                "RP/LP%",
                "RENTEDDATE",
                "LEASETERMS_SHORT",
                "ROOMS",
                "BEDS",
                "BATHSFULLTOTAL",
                "BATHSHALFTOTAL",
                "BATHSTOTAL",
                "SQFTAPPROX",
                "SUBDIVISION",
                "YEARBUILT",
                "PROPERTYTYPEPRIMARY_SHORT",
                "PROPSUBTYPERN",
                "LOCATION_SHORT",
                "PRERENTREQUIRE_SHORT",
                "OWNERPAYS_SHORT",
                "TENANTPAYS_SHORT",
                "TENANTUSEOF_SHORT",
                "RENTINCLUDES_SHORT",
                "RENTTERMS_SHORT",
                "LENGTHOFLEASE",
                "AVAILABLE_SHORT",
                "AMENITIES_SHORT",
                "APPLIANCES_SHORT",
                "LAUNDRYFAC",
                "FURNISHINFO_SHORT",
                "PETS_SHORT",
                "PARKNBRAVAIL",
                "DRIVEWAYDESC_SHORT",
                "BASEMENT_SHORT",
                "BASEDESC_SHORT",
                "GARAGECAP",
                "HEATSRC_SHORT",
                "HEATSYSTEM_SHORT",
                "COOLSYSTEM_SHORT",
                "WATER_SHORT",
                "UTILITIES_SHORT",
                "FLOORS_SHORT",
                "SEWER_SHORT",
                "TENLANDCOMM_SHORT",
                "REMARKSAGENT",
                "REMARKSPUBLIC",
                "SHOWSPECIAL",
            ]

            return df[columns]

    @staticmethod
    def s3_key_exists_with_any_extension(bucket: str, file_key_without_extension: str, **kwargs):
        response = kwargs["s3_client"].list_objects_v2(
            Bucket=bucket,
            Prefix=file_key_without_extension
        )

        for obj in response.get("Contents", []):
            object_key = obj["Key"]
            object_extension = os.path.splitext(object_key)[1]

            if object_key.startswith(file_key_without_extension) and object_extension:
                return True

        return False

    def save_metadata(self):

        # db = 'gsmls_event_log_new'
        db = 'backfill_event_log'

        metadata = pd.DataFrame(self.download_log)
        metadata.columns = metadata.columns.str.lower()
        metadata.to_sql(db, con=self.engine,
                        if_exists="append", index=False)
        self.download_log = GSMLS.create_download_log()

    @staticmethod
    def scrape_property_metadata(dict_var, driver_var, history_xpath,**kwargs):

        # If it exists, switch to new window and scrape everything, else pass and append None to list
        # Focus on client full window

        property_history = {}
        standard_archive = {
            'Status': None,
            'List_Date': None,
            'Original_listing_Price': None,
            'List_Price': None,
            'Under_Contract_Date': None,
            'Sold_OM_Date': None,
            'Sales_Price': None,
            'DOM': None
        }

        if history_xpath is not None:
            if kwargs['open_windows']['Property Archive'] is None:
                driver_var.switch_to.window(kwargs['open_windows']['Client Full'])
                WebDriverWait(driver_var, 30).until(
                    EC.visibility_of_element_located((By.XPATH, history_xpath))
                ).click()
                kwargs['open_windows']['Property Archive'] = \
                [window for window in driver_var.window_handles if window not in kwargs['open_windows'].values()][-1]
                driver_var.switch_to.window(kwargs['open_windows']['Property Archive'])
            else:
                driver_var.switch_to.window(kwargs['open_windows']['Client Full'])

                try:
                    WebDriverWait(driver_var, 30).until(
                        EC.visibility_of_element_located((By.XPATH, history_xpath))
                    ).click()
                    driver_var.switch_to.window(kwargs['open_windows']['Property Archive'])
                except InvalidSessionIdException:
                    current_window = [window for window in driver_var.window_handles if window not in kwargs['open_windows'].values()][-1]
                    if current_window != kwargs['open_windows']['Property Archive']:
                        kwargs['open_windows']['Property Archive'] = current_window
                    driver_var.switch_to.window(kwargs['open_windows']['Property Archive'])

            try:
                GSMLS.explicit_page_load(
                    "Property Archive Summary", driver_var, prop_id=kwargs['listing_id'],
                    window_id=kwargs['open_windows']['Property Archive']
                )

                soup = BeautifulSoup(driver_var.page_source, "html.parser")
                archive_report = soup.find("div", {"id": "shortrpt"})
                main_table = archive_report.tbody.tbody

                for row in main_table.find_all("tr"):

                    temp_history = deepcopy(standard_archive)
                    cells = row.find_all("td")
                    old_mlsnum = cells[0].get_text(strip=True)
                    property_history.setdefault(old_mlsnum, temp_history)
                    property_history[old_mlsnum]['Status'] = cells[2].get_text(strip=True)
                    property_history[old_mlsnum]['List_Date'] = cells[6].get_text(strip=True)
                    property_history[old_mlsnum]['Original_listing_Price'] = cells[7].get_text(strip=True)
                    property_history[old_mlsnum]['List_Price'] = cells[8].get_text(strip=True)
                    property_history[old_mlsnum]['Under_Contract_Date'] = cells[10].get_text(strip=True)
                    property_history[old_mlsnum]['Sold_OM_Date'] = cells[11].get_text(strip=True)
                    property_history[old_mlsnum]['Sales_Price'] = cells[12].get_text(strip=True)
                    property_history[old_mlsnum]['DOM'] = cells[13].get_text(strip=True)

                dict_var["HISTORY"].append(property_history)

            except TimeoutException:
                dict_var["HISTORY"].append("None")

        else:
            dict_var["HISTORY"].append("None")

    @staticmethod
    def scrape_sidebar_xpaths(driver_var, sys_id, **kwargs):

        # Locate the media window (start from the first_media_link to click the mlsnum)
        # Use BeautifulSoup to scrape all {div, {class:sidebar-button select}}

        GSMLS.explicit_page_load(
            "Client Full", driver_var, prop_id=sys_id,
                    window_id=kwargs['open_windows']['Client Full']
        )

        soup = BeautifulSoup(driver_var.page_source, "html.parser")
        sidebar_media = soup.find("div", {"class": "sidebar-button select media media-hover-element"})
        sidebar_items = soup.find_all("div", {"class": "sidebar-button select"})
        # Search for property media tab
        if sidebar_media.find("span", {"class": "fa fa-image fa-lg"}):
            media_xpath = f"//*[@id={sys_id}]/div/div[1]/div/div[4]"
        else:
            media_xpath = None
        # Search for property history tab
        for tab_idx, tab in enumerate(sidebar_items):
            if tab.find("span", {"class": "fa fa-history fa-lg"}):
                history_xpath = f"//*[@id={sys_id}]/div/div[1]/div/div[6]"
                break
            elif tab_idx < len(sidebar_items) - 1:
                continue
            else:
                history_xpath = None

        return media_xpath, history_xpath

    def scrape_image_links_and_documents(self, dict_var, driver_var, media_xpath, **kwargs):

        # If it exists, switch to new window and scrape everything, else pass and append None to list
        # Focus on client full window

        image_dictionary = {}

        if media_xpath is not None:
            try:
                if kwargs['open_windows']['Media Page'] is None:
                    WebDriverWait(driver_var, 30).until(
                        EC.visibility_of_element_located((By.XPATH, media_xpath))
                    ).click()
                    kwargs['open_windows']['Media Page'] = [window for window in driver_var.window_handles if window not in kwargs['open_windows'].values()][-1]
                    driver_var.switch_to.window(kwargs['open_windows']['Media Page'])
                else:
                    try:
                        WebDriverWait(driver_var, 30).until(
                            EC.visibility_of_element_located((By.XPATH, media_xpath))
                        ).click()
                        driver_var.switch_to.window(kwargs['open_windows']['Media Page'])
                    except InvalidSessionIdException:
                        current_window = [window for window in driver_var.window_handles if window not in kwargs['open_windows'].values()][-1]
                        if current_window != kwargs['open_windows']['Media Page']:
                            kwargs['open_windows']['Media Page'] = current_window
                        driver_var.switch_to.window(kwargs['open_windows']['Media Page'])


                GSMLS.explicit_page_load(
                    "Media Page", driver_var, prop_id=kwargs['listing_id'],
                    window_id=kwargs['open_windows']['Media Page']
                )

                soup = BeautifulSoup(driver_var.page_source, "html.parser")
                images_list = soup.find_all("div", {"class": "imageReportContainer"})

                try:
                    raw_property_address = (soup.find("div", {"class": "imagesReportTitle"})
                                            .get_text(strip=True).split("•")[1].strip())
                    clean_address = GSMLS.clean_address(raw_property_address)
                    self.scrape_property_documents(driver_var, soup, clean_address,
                                                   kwargs['listing_id'], dict_var, **kwargs)

                except AttributeError:
                    # Cause by a blank image media page. raw_property_address will be NoneType and non-subscriptable
                    pass

                if len(images_list) > 0:

                    for image_num, image in enumerate(images_list):
                        # The high res image is in the value attribute of the first input tag
                        image_dictionary[
                            f"{clean_address} - {image.get_text(strip=True)} - {image_num}"
                        ] = image.input["value"]

                    dict_var["IMAGES"].append(image_dictionary)
                elif len(images_list) == 0:
                    dict_var["IMAGES"].append("None")
            except (TimeoutException, WebDriverException):
                dict_var["IMAGES"].append("None")
        else:
            dict_var["IMAGES"].append("None")

    def scrape_all_data(self, dict_var, driver_var, link_var, prop_id, **kwargs):

        kwargs['open_windows']["Client Full"] = client_full_window = GSMLS.locate_image_client_full_window(driver_var, link_var)
        GSMLS.explicit_page_load(
            "Client Full", driver_var, prop_id=prop_id, window_id=client_full_window
        )


        # Step 1: Scrape the listing IDs
        soup = BeautifulSoup(driver_var.page_source, "html.parser")
        outercontainer = (soup.find("div", {"id": "outerContainer"}).find("form")
                          .find("input", {"name": "sysIds"}))
        sys_ids = outercontainer["value"].split(",")

        # Step 2: Scrape the webpage and all associated high res image links starting from the first image link
        for listing_id in sys_ids[link_var - 1:]:

            kwargs['listing_id'] = listing_id
            media_xpath, history_xpath = GSMLS.scrape_sidebar_xpaths(driver_var, listing_id, **kwargs)

            self.scrape_image_links_and_documents(dict_var, driver_var, media_xpath, **kwargs)  # change this name
            GSMLS.scrape_property_metadata(dict_var, driver_var, history_xpath, **kwargs)
            driver_var.switch_to.window(kwargs['open_windows']['Client Full'])

            if listing_id != sys_ids[-1]:
                try:
                    # Step 4: Find 'NEXT' link to cycle through the list of property pictures
                    time.sleep(random.uniform(0.8, 1.7))
                    next_button = WebDriverWait(driver_var, 30).until(
                        EC.presence_of_element_located(
                            (By.XPATH, "//a[normalize-space()='Next']")
                        )
                    )
                    next_button.click()
                    GSMLS.explicit_page_load(
                        "Client Full", driver_var, prop_id=prop_id, window_id=client_full_window
                    )
                except UnexpectedAlertPresentException:
                    # This alert is raised when the 'Next' button is clicked
                    # and there are no more properties left in the list
                    alert = Alert(driver_var)
                    alert.accept()
                    driver_var.close()
            else:
                for pages in ["Property Archive", "Media Page", "Client Full"]:
                    if kwargs['open_windows'][pages] is not None:
                        driver_var.switch_to.window(kwargs['open_windows'][pages])
                        driver_var.close()

    def scrape_municipalities(self, county_id, driver_var):

        GSMLS.set_county(1, county_id, driver_var)
        time.sleep(1)  # Latency period added in order to load and scrape city names
        self.find_cities(county_id, driver_var.page_source)
        GSMLS.set_county(1, county_id, driver_var)

    def scrape_property_documents(self, driver_var, soup, address, sys_id, data_dict, **kwargs):

        search_pattern = re.compile(r'method=getDocument&docId=(\d{5,7})&lstngmlsnum=(\d{5,7})')
        target_doc_list = ['Seller Disclosure', 'Survey', 'Floor Plans', 'Additional Disclosures']
        documents_table = soup.find('div', {'class': 'flex-row'}).tbody
        metadata = {
            'Documents': {}
        }

        if documents_table is not None:

            raw_documents_list = documents_table.find_all('tr')

            for idx, doc in enumerate(raw_documents_list):
                document_link = doc.find_all('td')[1]
                document_type = document_link.get_text(strip=True)
                if document_type in target_doc_list:
                    id_matches = search_pattern.search(str(document_link.a['href']))
                    doc_id = id_matches.group(1)
                    mls_id = id_matches.group(2)
                    filename = f'{mls_id}_{doc_id}.pdf'
                    s3_path = GSMLS.create_s3_document_path('pdf', address=address,
                                                            document_type=document_type, **kwargs)
                    xpath = f"//*[@id={sys_id}]/div/div[2]/div/table/tbody/tr[{idx+1}]/td[2]/a"
                    download = WebDriverWait(driver_var, 30).until(EC.element_to_be_clickable(
                            (By.XPATH, xpath)))

                    if self.does_file_already_exist(filename) is not True:
                        download.click()
                    metadata['Documents'].update({filename: s3_path})
            data_dict['DOCUMENTS'].append(metadata)
        else:
            metadata['Documents'].update({'No_Documents': None})
            data_dict['DOCUMENTS'].append(metadata)

    def scrape_state_data(self, driver_var):

        if self.municipalities == {}:
            page_results = driver_var.page_source
            GSMLS.page_search(2, page_results, driver_var)
            time.sleep(2)  # Build-in latency to let the page load

            # Scrape all the county and municipality targets
            self.create_state_dictionary(driver_var)

        page_results = driver_var.page_source
        GSMLS.page_search(1, page_results, driver_var)
        GSMLS.explicit_page_load("Advanced Search", driver_var)

    @staticmethod
    def search_listing(mls_number, driver_var, logger_var, mls_address=None):
        # Type in the MLS number or address. Create own function thats able to use both if necessary
        search_listing = WebDriverWait(driver_var, 30).until(
            EC.presence_of_element_located((By.ID, "qcksrchmlstxt"))
        )
        search_listing.click()
        search_listing.send_keys(mls_number)

        time.sleep(3.5)  # Built in latency to allow the table to populate
        page_results = driver_var.page_source

        return page_results

    @staticmethod
    def send_to_aws(bucket, file_key, target_file=None, **kwargs):

        if os.path.isfile(target_file):

            try:
                # Check if file exists in AWS S3 bucket
                kwargs["s3_client"].head_object(Bucket=bucket, Key=file_key)

            except ClientError as e:  # File does not exist in AWS S3 Bucket
                if e.response["Error"]["Code"] == "404":
                    kwargs["s3_client"].upload_file(target_file, bucket, file_key)
                else:
                    raise

    @staticmethod
    def sendfile2trash():

        print(' ==== DELETING FILES ==== ')
        base_path = get_filepath("downloads")
        for file in os.listdir(base_path):
            path_to_file = os.path.join(base_path, file)
            if os.path.isfile(path_to_file):
                os.remove(path_to_file)

    @staticmethod
    def set_city(search_type, city_id_var, driver_var):

        if search_type == 1:
            click_city = WebDriverWait(driver_var, 30).until(
                EC.presence_of_element_located((By.ID, city_id_var))
            )
            click_city.click()
        else:
            # The ID variable should have "town" in front of it
            click_city = WebDriverWait(driver_var, 30).until(
                EC.presence_of_element_located((By.ID, "town" + str(city_id_var)))
            )
            click_city.click()

    @staticmethod
    def set_county(search_type, county_id_var, driver_var):

        if search_type == 1:
            click_county = WebDriverWait(driver_var, 30).until(
                EC.presence_of_element_located((By.ID, county_id_var))
            )
            click_county.click()
        else:
            # The ID variable should have "county" in front of it
            click_county = WebDriverWait(driver_var, 30).until(
                EC.presence_of_element_located((By.ID, "county" + str(county_id_var)))
            )
            click_county.click()

    def set_dates(self, date_range, driver_var):

        ids_list = [
            ("STATUSDATEmin", "STATUSDATEmax")]

        tax_ids = [("SALEDATEmin", "SALEDATEmax")]

        # XPath ID values which correspond to the status date tabs for each property type
        values = {
            "RES": [12],
            "MUL": [13],
            "LND": [8],
            "RNT": [14],
            "TAX": [81],
        }

        if self.prop_type in ["RES", "MUL", "LND", "RNT"]:
            target_list = ids_list
        else:
            target_list = tax_ids

        for value, daterangeids in zip(values[self.prop_type], target_list):
            # Locate and click the target tab
            x_path = f'//*[@id="advance-search-fields"]/li[{value}]'
            target_tab = WebDriverWait(driver_var, 30).until(
                EC.presence_of_element_located((By.XPATH, x_path))
            )
            target_tab.click()
            time.sleep(1)

            starting_close_date = WebDriverWait(driver_var, 30).until(
                EC.presence_of_element_located((By.ID, daterangeids[0]))
            )
            starting_close_date.click()  # Step 5: Choose start date
            AC(driver_var).key_down(Keys.CONTROL).send_keys("A").key_up(
                Keys.CONTROL
            ).send_keys(date_range[0]).perform()
            ending_close_date = WebDriverWait(driver_var, 30).until(
                EC.presence_of_element_located((By.ID, daterangeids[1]))
            )
            ending_close_date.click()  # Step 6: Choose end date
            AC(driver_var).key_down(Keys.CONTROL).send_keys("A").key_up(
                Keys.CONTROL
            ).send_keys(date_range[1]).perform()

    def set_dates_lists(self, year, start_date):

        if self.start_date is None:
            self.start_date = start_date
            start_date_list = start_date.strftime("%Y-%m-%d %H:%M:%S").split("-")
        else:
            start_date_list = self.start_date.strftime("%Y-%m-%d %H:%M:%S").split("-")

        if self.timeframe == 'mixed':
            stop_date_list = [year, 12, 31]
        else:
            stop_date_list = datetime.now().date().strftime("%Y-%m-%d").split("-")

        return start_date_list, stop_date_list

    def set_metadata(self, metadata: pd.DataFrame, last_row: int):

        self.last_scraped_qtr = metadata.loc[last_row, "quarter"]
        self.last_scraped_year = metadata.loc[last_row, "year_"]
        self.last_scraped_county = metadata.loc[last_row, "county"]
        self.last_scraped_muni = metadata.loc[last_row, "municipality"]
        self.finished = metadata.loc[last_row, "finished"]
        self.last_scraped_property_type = metadata.loc[last_row, "property_type"]
        self.alt_split_type = metadata.loc[last_row, "split_type"]
        self.last_timeframe = metadata.loc[last_row, "timeframe"]
        last_start_date = metadata.loc[last_row, "start_date"]
        last_date_scraped = metadata.loc[last_row, "date_produced"]
        if self.alt_split_type is not None:
            self.generate_level_sets()
        self.assign_timeframe()
        print(f" ==== ALT. SPLIT TYPE: {self.alt_split_type} ====")
        print(f" ==== LAST START DATE: {last_start_date} ====")
        print(f" ==== LAST DATE PRODUCED: {last_date_scraped} ====")
        print(f" ==== LEVEL SET: {self.level_set} ====")
        print(f" ==== SCRAPED COUNTY: {self.last_scraped_county} ====")
        print(f" ==== SCRAPED MUNICIPALITY: {self.last_scraped_muni} ====")
        print(f" ==== SCRAPED FINISHED: {self.finished} ====")
        print(f" ==== SCRAPED PROPERTY TYPE: {self.last_scraped_property_type} ====")
        print(f" ==== SCRAPED QUARTER: {self.last_scraped_qtr} ====")
        print(f" ==== SCRAPED YEAR: {self.last_scraped_year} ====")
        print(f" ==== LAST SCRAPED TIMEFRAME: {self.last_timeframe} ====")
        print(f" ==== CURRENT TIMEFRAME: {self.timeframe} ==== ")

        return last_start_date, last_date_scraped

    def set_start_date(self, last_start_date=None, last_date_scraped=None):

        # Block is initiated on program start
        # self.start_date is used to understand what date the program should start scraping from
        # A historic or mixed timeframe will always start on Jan. 1st of the last scraped year
        default_date = f'{self.last_scraped_year}-01-01 00:00:00'
        if self.timeframe == 'historic':
            self.start_date = datetime.strptime(default_date, '%Y-%m-%d %H:%M:%S')
            print(f" ==== SCRAPPING HISTORICAL DATA FROM DEFAULT DATE ==== ")
            print(f" ==== START DATE : {self.start_date} ==== ")

        elif self.timeframe == 'mixed':
            if last_start_date == default_date:
                self.start_date = datetime.strptime(default_date, '%Y-%m-%d %H:%M:%S')
                print(f" ==== SCRAPPING MIXED DATA FROM DEFAULT DATE ==== ")
            elif self.last_scraped_county != 30:
                self.start_date = last_start_date
                print(f" ==== SCRAPPING MIXED DATA FROM SAVED DATE ==== ")
            elif self.last_scraped_county == 30 and self.last_scraped_muni != "White Twp.":
                self.start_date = last_start_date
                print(f" ==== SCRAPPING MIXED DATA FROM SAVED DATE ==== ")
            elif self.last_scraped_county == 30 and self.last_scraped_muni == "White Twp." and self.finished == 'No':
                self.start_date = last_start_date
                print(f" ==== SCRAPPING MIXED DATA FROM SAVED DATE ==== ")
            else:
                print(f" ==== ALL DATA FROM MIXED TIMEFRAME HAS BEEN ACQUIRED. GENERATING NEW START DATE ==== ")

        else:
            if self.start_date is None:
                default_date = f'{datetime.now().year}-01-01 00:00:00'
                self.start_date = datetime.strptime(default_date, '%Y-%m-%d %H:%M:%S')
            # Date produced is the date the program scraped that data
            # For a current timeframe, date of last run + 1 day will be new start date
            if self.last_timeframe == 'historic' and self.timeframe == 'current_max':
                # Should be a one-time search to pull the last "current" timeframe date
                self.start_date = self.get_latest_production_date()
            elif self.last_scraped_county == 30 and self.last_scraped_muni == "White Twp." and self.finished == "Yes":
                self.start_date = last_date_scraped + timedelta(days=1)
                print(f" ==== SCRAPPING NEW DATA FROM NEXT START DATE ==== ")
            else:
                self.start_date = last_start_date
                print(f" ==== SCRAPPING NEW DATA FROM SAVED DATE ==== ")

            print(f" ==== START DATE : {self.start_date} ==== ")

    @staticmethod
    def show_results(driver_var):

        show_results = WebDriverWait(driver_var, 30).until(
            EC.presence_of_element_located((By.CLASS_NAME, "show"))
        )
        show_results.click()

        # Search for the message box div and check if the container is active
        try:
            # WebDriverWait(driver_var, 10).until(
            #     lambda d: d.execute_script("return document.readyState") == "complete"
            # )
            # WebDriverWait(driver_var, 5).until(
            #     EC.presence_of_element_located((By.XPATH, "//div[@id='message-box-container']")))
            WebDriverWait(driver_var, 30).until(
                EC.presence_of_element_located(
                    (By.XPATH, "//div[@class='popup_inner']")
                )
            )
            WebDriverWait(driver_var, 30).until(
                EC.visibility_of_element_located(
                    (By.XPATH, "//h2[normalize-space()='Alert']")
                )
            )
        except TimeoutException:
            pass

        soup = BeautifulSoup(driver_var.page_source, "html.parser")
        # message_box_active = soup.find('div', {'id': 'message-box-container', 'class':'active-container'})
        message_box_active = soup.find(
            "div", {"id": "alert_popup", "class": "popup_outer active-container"}
        )

        if message_box_active is not None:
            box_message = message_box_active.find("div", {"class": "message"})
            message_text = box_message.get_text()

            if "500 records" in message_text:
                return False, True

            if "0 records" in message_text:
                return True, False

        else:
            return False, False

    @staticmethod
    def sign_out(driver_var):

        user = WebDriverWait(driver_var, 30).until(
            EC.presence_of_element_located((By.XPATH, '//*[@id="user"]/span[2]'))
        )
        user.click()
        sign_out_button = WebDriverWait(driver_var, 30).until(
            EC.presence_of_element_located((By.XPATH, '//*[@id="logout"]'))
        )
        sign_out_button.click()

    def split_search_dates(self, driver_var, **kwargs):
        """

        :param driver_var:
        :param kwargs:
        :return:
        """

        # Too many results were found, exit the alert popup and continue with script
        GSMLS.too_many_results(driver_var)
        split_type = 'quarterly'
        time_periods = self.create_timeframe_dict(kwargs["Year"], split_type=split_type)

        for qtr, daterange in time_periods.items():

            # Check program cutoff time
            assert datetime.now(tz=kwargs["time_zone"]) < kwargs["cutoff_time"], \
                "Program cutoff time reached. Saving progress and ending"

            if self.split_type_check(split_type, qtr) is False:
                continue
            self.set_dates([daterange[0], daterange[1]], driver_var)
            zero_results, too_many_results = GSMLS.show_results(driver_var)

            if zero_results is False and too_many_results is False:
                kwargs["New_Qtr"] = f"Q{qtr}_"
                self.input_download_log_data(split_type=split_type, split_index=qtr, **kwargs)
                self.results_found(driver_var, results_type=2, **kwargs)

            elif too_many_results is True:
                # Monthly timeframe
                GSMLS.too_many_results(driver_var)
                # Properly capture the parent timeframe. Creates a checkpoint to reference in the event of a program failure
                self.input_download_log_data(split_type='quarterly', split_index=qtr, results_found='Yes', **kwargs)
                start_month = int(daterange[0][:2])
                split_type = 'monthly'
                monthly_periods = self.create_timeframe_dict(kwargs["Year"],
                                                             split_type=split_type, start_month=start_month)

                for month, daterange1 in monthly_periods.items():

                    assert datetime.now(tz=kwargs["time_zone"]) < kwargs["cutoff_time"], \
                        "Program cutoff time reached. Saving progress and ending"

                    if self.split_type_check(split_type, month) is False:
                        continue
                    self.set_dates([daterange1[0], daterange1[1]], driver_var)
                    zero_results, too_many_results = GSMLS.show_results(driver_var)

                    if zero_results is False and too_many_results is False:
                        kwargs["New_Qtr"] = f"Q{qtr}_M{GSMLS.string_month(month)}"
                        self.input_download_log_data(split_type=split_type, split_index=month, **kwargs)
                        self.results_found(driver_var, results_type=2, **kwargs)

                    elif too_many_results is True:
                        # Weekly timeframe
                        GSMLS.too_many_results(driver_var)
                        self.input_download_log_data(split_type='monthly', split_index=month,
                                                     results_found='Yes', **kwargs)
                        start_month = int(daterange1[0][:2])
                        split_type = 'weekly'
                        weekly_periods = self.create_timeframe_dict(kwargs["Year"],
                                                                    split_type=split_type, start_month=start_month)

                        for week, daterange2 in weekly_periods.items():

                            assert datetime.now(tz=kwargs["time_zone"]) < kwargs["cutoff_time"], \
                                "Program cutoff time reached. Saving progress and ending"

                            if self.split_type_check(split_type, week) is False:
                                continue
                            self.set_dates([daterange2[0], daterange2[1]], driver_var)
                            zero_results, too_many_results = GSMLS.show_results(driver_var)

                            if zero_results is False and too_many_results is False:
                                kwargs["New_Qtr"] = f"Q{qtr}_M{GSMLS.string_month(month)}_W{week}"
                                self.input_download_log_data(split_type=split_type, split_index=week, **kwargs)
                                self.results_found(driver_var, results_type=2, **kwargs)

                            elif too_many_results is True:

                                # Scrape the first 500 results given
                                GSMLS.too_many_results(driver_var, giveup="Yes")
                                kwargs["New_Qtr"] = f"Q{qtr}_M{GSMLS.string_month(month)}_W{week}500"
                                self.input_download_log_data(split_type=split_type, split_index=week, **kwargs)
                                self.results_found(driver_var, results_type=2, **kwargs)

    def split_type_check(self, split_type, num):
        """
        Evaluate the current split type with the self.level_set dictionary.
        The for loop index needs to match the value stored in the dictionary
        for that split type in order to proceed to the correct scrape date
        """

        # If the current loop cycle doesn't match the one stored in the level set, continue
        if num < self.level_set[split_type]:
            return False

        else:
            print(f' ==== SPLIT TYPE MATCHED. SCRAPING FROM {split_type} TIMEFRAME ==== ')
            print(f" ==== LEVEL SET: {self.level_set} ====")
            # If it does match, and the cycle value is greater than zero, reset the value
            if self.level_set[split_type] > 0:
                self.level_set[split_type] = 0

            # If this current split_type matches the global split_type reset values
            if self.alt_split_type == split_type:
                self.alt_split_type = None

                # If the program previously finished scraping this cycle, reset the value
                if self.finished == 'Yes':
                    self.finished = None
                    return False

            return True

    @staticmethod
    def store_property_documents(data_dict, base_path, bucket, **kwargs):

        print(' ==== STORING PROPERTY FILES IN AWS S3 ==== ')

        for i in data_dict['DOCUMENTS']:
            for filename, s3_path in i['Documents'].items():
                if filename != 'No_Documents':
                    target_path = os.path.join(base_path, filename)
                    GSMLS.send_to_aws(bucket, s3_path, target_path, **kwargs)

        print(' ==== PROPERTY FILE STORAGE IN AWS S3 IS COMPLETE ==== ')

    def store_raw_data(self, data_dict, **kwargs):

        base_path = get_filepath("downloads")
        bucket = "amzn-s3-gsmls-datalake"

        self.store_relational_data(base_path, bucket, **kwargs)
        GSMLS.store_property_documents(data_dict, base_path, bucket, **kwargs)
        self.download_log["Data_Lake_Storage"][-1] = "Yes"
        GSMLS.sendfile2trash()

    def store_relational_data(self, base_path, bucket, **kwargs):

        print(' ==== STORING DATA FILES IN AWS S3 ==== ')

        if self.download_log['File_Type'][-1] in ['both', 'tsv']:
            target_file = os.path.join(base_path, kwargs['Filename'] + '.tsv')
            file_key = GSMLS.create_s3_document_path('tsv', **kwargs)
        else:
            target_file = os.path.join(base_path, kwargs['Filename'] + '.xls')
            file_key = GSMLS.create_s3_document_path('xls', **kwargs)

        GSMLS.send_to_aws(bucket, file_key, target_file, **kwargs)
        print(' ==== DATA FILE STORAGE IN AWS S3 IS COMPLETE ==== ')


    @staticmethod
    def string_month(value):

        string_month = str(value)

        if len(string_month) == 1:
            return "0" + string_month

        else:
            return string_month

    @staticmethod
    def too_many_results(driver_var, giveup=None):

        if giveup is None:
            no_button = WebDriverWait(driver_var, 30).until(
                EC.presence_of_element_located((By.XPATH, "//input[@value='No']"))
            )
            no_button.click()

        elif giveup == "Yes":
            yes_button = WebDriverWait(driver_var, 30).until(
                EC.presence_of_element_located((By.XPATH, "//input[@value='Yes']"))
            )
            yes_button.click()

    def too_many_results_found(self, update_bar, driver_var, **kwargs):

        self.split_search_dates(driver_var, **kwargs)
        update_bar.update(1)
        self.set_dates(kwargs["Dates"], driver_var)
        self.click_target_tab("Town", driver_var)
        GSMLS.set_city(2, kwargs["Municipality_ID"], driver_var)

    def true_date(self):

        year = self.start_date.year
        month = self.start_date.month
        day = self.start_date.day

        return datetime(year, month, day, tzinfo=timezone('America/New_York'))

    def update_metadata(self):

        # All data from last run was scraped. Reset the value to scrape all new data
        if self.last_scraped_county == 30 and self.last_scraped_muni == "White Twp." and self.finished == "Yes":
            self.last_scraped_muni = None
            self.last_scraped_county = None
            if self.timeframe in ["historic", "mixed"]:
                self.last_scraped_year -= 1
                self.assign_timeframe()
                if self.last_scraped_year is not None:
                    default_date = f'{self.last_scraped_year}-01-01 00:00:00'
                    self.start_date = datetime.strptime(default_date, '%Y-%m-%d %H:%M:%S')
                    print(f" ==== NEW START DATE : {self.start_date} ==== ")
                else:
                    print(f" ==== ALL HISTORICAL DATA ACQUIRED. NEW TIMEFRAME CREATED: current_max ==== ")

    def value_generator(self, key_name, update_bar, values=None):

        instance_key_values = {
            'year': self.last_scraped_year,
            'property_type': self.last_scraped_property_type,
            'county': self.last_scraped_county,
            'municipality': self.last_scraped_muni
        }

        if key_name == 'county':
            values = self.municipalities

        if key_name in ['county', 'municipality']:

            for key, value_ in values.items():
                metadata_value = instance_key_values[key_name]
                # print(f'Last scraped municipality: {metadata_value}')
                # print(f' ==== {key_name} CURRENT KEY AND VALUES: {key}, {value_}')
                if metadata_value is not None:
                    if key_name == 'municipality':
                        target = value_
                    else:
                        target = key
                    # If target doesn't equal metadata value, continue
                    if target != metadata_value:
                        update_bar.update(1)
                        time.sleep(0.2)
                        continue

                    # If the target == metadata value, alt_split_type is None and the last scraped run completed
                    # skip this municipality in order to not produce duplicate data. This handles data that didn't
                    # require dates to be split
                    elif key_name == 'municipality' and self.alt_split_type is None and self.finished == 'Yes':
                        instance_key_values[key_name] = None
                        self.change_instance_var(key_name)
                        continue

                    else:
                        instance_key_values[key_name] = None
                        self.change_instance_var(key_name)

                        yield key, value_

                elif metadata_value is None:
                    yield key, value_

        else:

            for key in values:
                metadata_value = instance_key_values[key_name]

                if metadata_value is not None:
                    if key != metadata_value:
                        update_bar.update(1)
                        time.sleep(0.2)
                        continue
                    else:
                        instance_key_values[key_name] = None
                        self.change_instance_var(key_name)

                        yield key
                else:
                    yield key

    def zero_results_found(self, update_bar, driver_var, **kwargs):

        self.download_log["Results_Found"].append("No")
        self.download_log["Finished"][-1] = "Yes"
        GSMLS.no_results(driver_var)
        update_bar.update(1)
        kwargs["logger"].info(f"There is no GSMLS sales data available for {kwargs['Municipality']}")
        self.click_target_tab("Town", driver_var)
        GSMLS.set_city(2, kwargs["Municipality_ID"], driver_var)


    """
                                        ======= MAIN FUNCTIONS ======
    """

    @logger_decorator
    def main(self, driver_var, **kwargs):

        # Remove the logger decorator and just accept **kwargs
        logger = kwargs["logger"]
        f_handler = kwargs["f_handler"]
        c_handler = kwargs["c_handler"]
        kwargs['s3_client'] = boto3.client('s3')
        kwargs["data-producer"] = create_kafka_producer("data_producer", logger=logger, remote=True)

        try:

            # Check program cutoff time
            assert datetime.now(tz=kwargs["time_zone"]) < kwargs["cutoff_time"], \
                "Program cutoff time reached. Saving progress and ending"

            # Step 1: Login to the GSMLS
            GSMLS.login_load_main_page(driver_var, **kwargs)

            # Step 2: Scrape the county and municipality data
            # Choose the property search type
            self.scrape_state_data(driver_var)

            # Step 3: Create the time periods for which to search for data
            years = self.generate_years()
            with tqdm(total=len(years), desc="Years", colour="red") as year_bar:
                for idx, year in enumerate(self.value_generator('year', year_bar, years)):

                    time_periods = self.create_timeframe_dict(year, idx=idx)
                    logger.info(f'Timeframe: {time_periods}')

                    with tqdm(total=len(time_periods), desc="Qtr", colour="blue", position=1) as quarters_bar:
                        for qtr, date_range in time_periods.items():

                            kwargs["Qtr"] = qtr
                            kwargs["Dates"] = date_range
                            kwargs["Year"] = year

                            self.quarterly_sales_res(driver_var, **kwargs)
                            quarters_bar.update(1)

                    year_bar.update(1)

            # Step 5: Sign out
            GSMLS.sign_out(driver_var)
            return True

        except (TimeoutException, TimeoutError, AttributeError):
            exc = sys.exception()
            logger.warning(f"{repr(traceback.format_exception(exc))}")
            logger.info(
                "Selenium Webdriver Timeout has been experienced. Restarting program..."
            )

        except AssertionError as AE:
            logger.warning(f"{AE}")
            GSMLS.kill_logger(logger, f_handler, c_handler)
            self.save_metadata()
            GSMLS.sign_out(driver_var)
            raise AssertionError

        except (SyntaxError, DatabaseError) as e:
            print(f" ==== A SQL DATABASE ERROR HAS OCCURRED ==== \n{e}")
            raise DatabaseError

        except KeyboardInterrupt:
            # Press the stop button once in order for data to save
            logger.info("User has ended the program")
            GSMLS.kill_logger(logger, f_handler, c_handler)
            self.save_metadata()
            raise KeyboardInterrupt

        except BaseException:
            exc = sys.exception()
            logger.warning(f"{repr(traceback.format_exception(exc))}")
            logger.info("Unknown except has occurred:")

        finally:
            driver_var.quit()
            GSMLS.kill_logger(logger, f_handler, c_handler)
            self.save_metadata()

    def airflow_gsmls_producer(self, **kwargs):

        website = "https://mls.gsmls.com/member/"
        tz = timezone("America/New_York")
        kwargs["time_zone"] = tz

        while True:

            driver = create_selenium_webdriver()

            try:
                assert datetime.now(tz=tz) < kwargs["cutoff_time"], \
                    "Program cutoff time reached. Saving progress and ending"
                driver.maximize_window()
                driver.get(website)
                quit_program = self.main(driver, **kwargs)

                if quit_program is True:
                    break

            except (AssertionError, KeyboardInterrupt, NoBrokersAvailable):
                break

            except (SyntaxError, DatabaseError) as e:
                return e

            else:
                # Modify this so program can end properly on no errors
                self.load_metadata()

        return self.rows_counted[self.prop_type]

