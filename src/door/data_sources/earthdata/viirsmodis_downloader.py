import ast
from datetime import datetime
from typing import Generator

from pyhdf.SD import SD, SDC
import h5py
import os
import re
import xarray as xr
import rioxarray as rxr
import numpy as np

from .cmr_downloader import CMRDownloader

from d3tools.spatial import BoundingBox, crop_to_bb
from d3tools.timestepping import TimeStep
from d3tools.errors import GDAL_ImportError

class VIIRSMODISDownloader(CMRDownloader):

    # source: http://spatialreference.org/ref/sr-org/modis-sinusoidal/
    projection = 'PROJCS["unnamed",\
                  GEOGCS["Unknown datum based upon the custom spheroid", \
                  DATUM["Not specified (based on custom spheroid)", \
                  SPHEROID["Custom spheroid",6371007.181,0]], \
                  PRIMEM["Greenwich",0],\
                  UNIT["degree",0.0174532925199433]],\
                  PROJECTION["Sinusoidal"], \
                  PARAMETER["longitude_of_center",0], \
                  PARAMETER["false_easting",0], \
                  PARAMETER["false_northing",0], \
                  UNIT["Meter",1]]'

    file_ext = ['.hdf', '.h5']

    default_options = {
        'variables': None,
        'make_mosaic': True,
        'crop_to_bounds': True,
        'keep_tiles_naming': False,
        'selected_tiles' : None
    }

    # we need to add the version=2.0 to the URL to get the correct response for the snow product (for FAPAR it doesn't matter)
    cmr_url='https://cmr.earthdata.nasa.gov/search/granules.json?version=2.0'

    def __init__(self, product:str, satellite: str|None = None) -> None:
        """
        Initializes the CMRDownloader class.
        """
        super().__init__(product.lower())
        
        try:
            from osgeo import gdal
        except ImportError:
            raise GDAL_ImportError(function = f'door.{self.name}')

        if satellite is None:
            satellite = self.default_satellite

        if satellite not in self.product_id:
            raise ValueError(f'Satellite {satellite} not available for product {product}. Choose one of {self.product_id.keys()}')
        self.product_id = self.product_id[satellite]
        self.satellite  = satellite

    def build_mosaics_from_hdf5(self,
                                files: list[str],
                                layers: dict) -> None:
        """
        Build a mosaic for each layer from a list of HDF5 files.
        """
        from osgeo import gdal

        lids = [l['id'] for l in layers.values()]

        # Get the layers from the HDF5 files
        hdf5_datasets = {l: [] for l in lids}
        for file in files:
            these_hdf5_datasets = self.get_layers_from_hdf5(file, lids)
            for lid in these_hdf5_datasets:
                hdf5_datasets[lid].append(these_hdf5_datasets[lid])

        # Create virtual mosaics of the HDF5 datasets and save to disk
        mosaics = {l: None for l in lids}
        for lid in lids:
            vrt_ds = gdal.BuildVRT('', hdf5_datasets[lid])
            mosaics[lid] = vrt_ds

        return mosaics
    
    def get_layers_from_hdf5(self,
                             hdf5_file: str,
                             layer_ids: list[int]) -> dict[int, object]:
        """Open selected HDF5 layers as configured GDAL datasets.

        Args:
            hdf5_file: HDF5 file containing the requested subdatasets.
            layer_ids: Integer positions of the subdatasets to open.

        Returns:
            Mapping from each requested layer position to its open GDAL dataset.

        Raises:
            ImportError: If the optional GDAL bindings are unavailable.

        Note:
            The return annotation deliberately avoids importing the optional GDAL
            package at module import time.
        """
        from osgeo import gdal

        # Create a dict to hold the HDF5 datasets, one for each layer
        hdf5_datasets = {l: [] for l in layer_ids}

        # Open the HDF5 file and add to the list
        src_ds = gdal.Open(hdf5_file)
        layers_ds = src_ds.GetSubDatasets()
        for lid in layer_ids:
            src_layer = gdal.Open(layers_ds[lid][0])
            geotranform = self.get_geotransform(layers_ds[lid][0])
            projection = self.projection
            src_layer.SetGeoTransform(geotranform)
            src_layer.SetProjection(projection)
            hdf5_datasets[lid] = src_layer

        return hdf5_datasets

    @staticmethod
    def get_urls_in_timestep(url_list: list[str], timestep: TimeStep) -> list[str]:
        """
        Get the URLs that are in the timestep.
        This is an issue only on the first timestep of the year because it overlaps with the previous year.
        """
        filenames = [os.path.basename(url) for url in url_list]
        date_code = [name.split('.')[1] for name in filenames]
        years     = [int(code[1:5]) for code in date_code]
        keep      = [year == timestep.year for year in years]
        return [url for url, k in zip(url_list, keep) if k]

    def _get_data_ts(self,
                     timestep: TimeStep,
                     space_bounds: BoundingBox,
                     tmp_path: str) -> Generator[tuple[xr.DataArray, dict], None, None]:
        """
        Get data from the CMR.
        """
        from osgeo import gdal

        url_list = self.cmr_search(timestep, space_bounds)
        url_list = self.get_urls_in_timestep(url_list, timestep)

        if not url_list:
            return None

        if self.make_mosaic:
            # download the files (all together)
            file_list = self.download(url_list, tmp_path)
            # build the mosaic (one for each layer)
            # this is better to do all at once, so that we open the HDF5 file only once
            mosaics = self.build_mosaics_from_hdf5(file_list, self.variables)
            # from here on, we work on layers (i.e. variables) individually
            for varname, variable in self.variables.items():
                dataset = mosaics[variable['id']]
                # save to a temporary file, to reopen it as a xarray dataset
                tmp_file = os.path.join(tmp_path, f'mosaic_{varname}.tif')
                
                gdal.Translate(tmp_file, dataset, options=gdal.TranslateOptions(format='GTiff', creationOptions=['COMPRESS=LZW']))
                dataset = None
                if self.crop_to_bounds:
                    data = crop_to_bb(tmp_file, space_bounds)
                else:
                    data = rxr.open_rasterio(tmp_file)

                data = self.set_attributes(data, variable)
                yield data, {'variable': varname}
        else:
            for tile, url in enumerate(url_list):
                file = self.download([url], tmp_path)[0]
                ids = [variable['id'] for variable in self.variables.values()]
                these_hdf5_datasets = self.get_layers_from_hdf5(file, ids)
                for varname, variable in self.variables.items():
                    dataset = these_hdf5_datasets[variable['id']]
                    if self.keep_tiles_naming:
                        pattern = re.compile(r'h\d+v\d+')
                        tile_name = re.search(pattern, file).group()
                    else:
                        tile_name = str(tile)

                    # save to a temporary file, to reopen it as a xarray dataset
                    tmp_file = os.path.join(tmp_path, f'{varname}_{tile}.tif')
                    gdal.Translate(tmp_file, dataset, options=gdal.TranslateOptions(format='GTiff', creationOptions=['COMPRESS=LZW']))
                    dataset = None

                    if self.crop_to_bounds:
                        data = crop_to_bb(tmp_file, space_bounds)
                    else:
                        data = rxr.open_rasterio(tmp_file)

                    data = self.set_attributes(data, variable)
                    yield data, {'variable': varname, 'tile': tile_name}           

    def set_attributes(self, dataset: xr.DataArray, varopts: dict) -> xr.DataArray:
        """
        Set the attributes of the dataset.
        """

        valid_range = varopts['valid_range']
        fill_value = varopts['fill_value']
        scale_factor = varopts.get('scale_factor', None)

        if valid_range is not None:
            dataset.values = np.where((dataset.values >= valid_range[0]) & (dataset.values <= valid_range[1]), dataset.values, fill_value)

        dataset.attrs['valid_range']  = valid_range
        dataset.attrs['_FillValue']   = fill_value
        dataset.attrs['scale_factor'] = scale_factor

        return dataset

class VIIRSDownloader(VIIRSMODISDownloader):

    source = 'VIIRS'
    name = 'VIIRS_downloader'
    default_satellite = 'SNPP'

    available_products = {
        'fapar': {
            'provider'   : 'LPDAAC_ECS',
            'freq'       : '8-day',
            'version'    : '002',
            'product_id' : {'SNPP'  : 'VNP15A2H',
                            'JPSS1' : 'VJ115A2H', 'NOAA20' : 'VJ115A2H',
                            'JPSS2' : 'VJ215A2H', 'NOAA21' : 'VJ215A2H'}
        },
        'phenology': {
            'provider'   : 'LPDAAC_ECS',
            'freq'       : 'annual',
            'version'    : '001',
            'product_id' : {'SNPP':'VNP22Q2'},
        },
        'snow': {
            'provider'   : 'NSIDCDAAC_ECS',
            'freq'       : 'daily',
            'version'    : '002',
            'product_id' : {'SNPP'  : 'VNP10A1',
                            'JPSS1' : 'VJ110A1', 'NOAA20' : 'VJ110A1',
                            'JPSS2' : 'VJ210A1', 'NOAA21' : 'VJ210A1'},
        }
    }

    available_variables = {
        'fapar': {
            'FAPAR'        : {'id': 0, 'valid_range': (0,100), 'fill_value' : 255, 'scale_factor': 0.01},
            'FAPAR_QC'     : {'id': 2, 'valid_range': (0,254), 'fill_value' : 255, 'scale_factor': 1   },
            'FAPAR_ExtraQC': {'id': 3, 'valid_range': (0,254), 'fill_value' : 255, 'scale_factor': 1   },
        },
        'phenology': {
            'GLSP_QC1'      : {'id': 5,  'valid_range': (0,254),   'fill_value' : 255,   'scale_factor': 1},
            'GLSP_GSStart1' : {'id': 9,  'valid_range': (1,32766), 'fill_value' : 32767, 'scale_factor': 1},
            'GLSP_GSEnd1'   : {'id': 11, 'valid_range': (1,32766), 'fill_value' : 32767, 'scale_factor': 1},
            'GLSP_QC2'      : {'id': 24, 'valid_range': (0,254),   'fill_value' : 255,   'scale_factor': 1},
            'GLSP_GSStart2' : {'id': 28, 'valid_range': (1,32766), 'fill_value' : 32767, 'scale_factor': 1},
            'GLSP_GSEnd2'   : {'id': 30, 'valid_range': (1,32766), 'fill_value' : 32767, 'scale_factor': 1},
        },
        'snow': {
            'Snow_AlgQA'      : {'id': 0, 'valid_range': (0,254), 'fill_value' : 255, 'scale_factor': 1},
            'Snow_QA'         : {'id': 1, 'valid_range': (0,254), 'fill_value' : 255, 'scale_factor': 1},
            'NDSI_Snow_Cover' : {'id': 3, 'valid_range': (0,254), 'fill_value' : 255, 'scale_factor': 1},
        }
    }
    
    # this is specific to VIIRS, different from MODIS!
    def get_geotransform(self, filename):
        """
        Get geotransform from dataset.
        """
        # get the filename of the metadata containing the geolocation
        metadata_filename = filename.split('"')[1]
        with h5py.File(metadata_filename, 'r') as f:
            metadata = f['HDFEOS INFORMATION']['StructMetadata.0'][()].split()
            metadata_list = [s.decode('utf-8').split('=') for s in metadata]

            # get the coordinates of the upper left and lower right corners
            self.ulx, self.uly = ast.literal_eval(
                [s[1] for s in metadata_list if s[0] == 'UpperLeftPointMtrs'][0]
            )
            self.lrx, self.lry = ast.literal_eval(
                [s[1] for s in metadata_list if s[0] == 'LowerRightMtrs'][0]
            )

            # get the size of the dataset (in pixels)
              # these lines are super hacky, but they work
            self.xsize = int([s[1] for s in metadata_list if s[0] == 'XDim'][0])
            self.ysize = int([s[1] for s in metadata_list if s[0] == 'YDim'][0])

        geotransform = (self.ulx, (self.lrx - self.ulx) / self.xsize, 0,
                                self.uly, 0, (self.lry - self.uly) / self.ysize)
        return geotransform

    @property
    def start(self):
        if self.satellite == 'SNPP':
            start = datetime(2012, 1, 19)
        elif self.satellite in ['JPSS1', 'NOAA20']:
            start = datetime(2018, 1, 1)
        elif self.satellite in ['JPSS2', 'NOAA21']:
            start = datetime(2023, 2, 10)

        if self.freq != 'annual':
            return start
        else:
            return datetime(start.year+1, 1, 1)
    
class MODISDownloader(VIIRSMODISDownloader):

    source = 'MODIS'
    name = 'MODIS_downloader'
    default_satellite = 'AQUA'

    available_products = {
        'et': {
            'provider'   : 'LPCLOUD',
            'freq'       : '8-day',
            'version'    : '061',
            'product_id' : {'AQUA':'MYD16A2', 'TERRA':'MOD16A2'},
        }
    }

    available_variables = {
        'et': {
            'ET'    : {'id': 0, 'valid_range': (0, 32700), 'fill_value' : 32767, 'scale_factor': 0.1},
            'PET'   : {'id': 2, 'valid_range': (0, 32700), 'fill_value' : 32767, 'scale_factor': 0.1},
            'ET_QC' : {'id': 4, 'valid_range': (0,254),    'fill_value' : 255,   'scale_factor': 1   },
        }
    }

    # this is specific to MODIS, different from VIIRS!
    def get_geotransform(self, filename):
        """
        Get geotransform from dataset.
        """
        # Get the filename of the metadata containing the geolocation
        metadata_filename = filename.split('"')[1]
        file = SD(metadata_filename, SDC.READ)
        metadata = file.attributes()

        # Extract and parse the StructMetadata.0 attribute
        struct_metadata = metadata['StructMetadata.0']

        # Use regular expressions to find the required geolocation information
        ulx_uly_pattern = re.compile(r'UpperLeftPointMtrs=\(([^)]+)\)')
        lrx_lry_pattern = re.compile(r'LowerRightMtrs=\(([^)]+)\)')
        xdim_pattern = re.compile(r'XDim=(\d+)')
        ydim_pattern = re.compile(r'YDim=(\d+)')

        ulx_uly = ulx_uly_pattern.search(struct_metadata).group(1).split(',')
        lrx_lry = lrx_lry_pattern.search(struct_metadata).group(1).split(',')
        xdim = xdim_pattern.search(struct_metadata).group(1)
        ydim = ydim_pattern.search(struct_metadata).group(1)

        # Get the coordinates of the upper left and lower right corners
        self.ulx, self.uly = map(float, ulx_uly)
        self.lrx, self.lry = map(float, lrx_lry)

        # Get the size of the dataset (in pixels)
        self.xsize = int(xdim)
        self.ysize = int(ydim)

        geotransform = (self.ulx, (self.lrx - self.ulx) / self.xsize, 0,
                        self.uly, 0, (self.lry - self.uly) / self.ysize)
        return geotransform

    @property
    def start(self):
        if self.satellite == 'AQUA':
            start = datetime(2002, 1, 1)
        elif self.satellite == 'TERRA':
            start = datetime(2002, 1, 1)

        if self.freq != 'annual':
            return start
        else:
            return datetime(start.year+1, 1, 1)
