import React, { useState, useEffect, useCallback } from 'react';
import { useNavigate } from 'react-router-dom';
import styled from 'styled-components';
import axios from 'axios';
import { motion, AnimatePresence } from 'framer-motion';
import { 
  Search, 
  Filter, 
  Grid, 
  List, 
  Calendar,
  Palette,
  User,
  Tag,
  ChevronDown,
  X,
  Heart,
  Info,
  TrendingUp,
  Clock,
  Star
} from 'lucide-react';

const Container = styled.div`
  min-height: 100vh;
  background: ${props => props.theme.colors.background};
`;

const Header = styled.div`
  background: white;
  box-shadow: ${props => props.theme.shadows.sm};
  padding: ${props => props.theme.spacing.xl} 0;
`;

const HeaderContent = styled.div`
  max-width: 1400px;
  margin: 0 auto;
  padding: 0 ${props => props.theme.spacing.lg};
`;

const Title = styled.h1`
  font-size: 2.5rem;
  font-weight: 700;
  color: ${props => props.theme.colors.text};
  margin-bottom: ${props => props.theme.spacing.md};
`;

const Subtitle = styled.p`
  font-size: 1.2rem;
  color: ${props => props.theme.colors.textLight};
  margin-bottom: ${props => props.theme.spacing.xl};
`;

const SearchSection = styled.div`
  display: flex;
  gap: ${props => props.theme.spacing.md};
  margin-bottom: ${props => props.theme.spacing.lg};
  flex-wrap: wrap;
`;

const SearchBar = styled.div`
  flex: 1;
  min-width: 300px;
  position: relative;
`;

const SearchInput = styled.input`
  width: 100%;
  padding: ${props => props.theme.spacing.md} ${props => props.theme.spacing.lg};
  padding-left: ${props => props.theme.spacing['3xl']};
  border: 2px solid ${props => props.theme.colors.gray300};
  border-radius: ${props => props.theme.borderRadius.full};
  font-size: 1rem;
  transition: all 0.3s ease;
  
  &:focus {
    outline: none;
    border-color: ${props => props.theme.colors.primary};
    box-shadow: 0 0 0 3px rgba(74, 144, 226, 0.1);
  }
`;

const SearchIcon = styled(Search)`
  position: absolute;
  left: ${props => props.theme.spacing.lg};
  top: 50%;
  transform: translateY(-50%);
  color: ${props => props.theme.colors.textMuted};
`;

const FilterButton = styled.button`
  background: white;
  border: 2px solid ${props => props.theme.colors.gray300};
  border-radius: ${props => props.theme.borderRadius.lg};
  padding: ${props => props.theme.spacing.md} ${props => props.theme.spacing.lg};
  display: flex;
  align-items: center;
  gap: ${props => props.theme.spacing.sm};
  cursor: pointer;
  transition: all 0.3s ease;
  font-weight: 500;
  
  &:hover {
    border-color: ${props => props.theme.colors.primary};
    color: ${props => props.theme.colors.primary};
  }
  
  &.active {
    background: ${props => props.theme.colors.primary};
    color: white;
    border-color: ${props => props.theme.colors.primary};
  }
`;

const ViewToggle = styled.div`
  display: flex;
  gap: ${props => props.theme.spacing.xs};
  border: 2px solid ${props => props.theme.colors.gray300};
  border-radius: ${props => props.theme.borderRadius.lg};
  padding: ${props => props.theme.spacing.xs};
`;

const ViewButton = styled.button`
  background: ${props => props.active ? props.theme.colors.primary : 'transparent'};
  color: ${props => props.active ? 'white' : props.theme.colors.text};
  border: none;
  border-radius: ${props => props.theme.borderRadius.md};
  padding: ${props => props.theme.spacing.sm};
  cursor: pointer;
  transition: all 0.3s ease;
  display: flex;
  align-items: center;
  justify-content: center;
  
  &:hover {
    background: ${props => props.active ? props.theme.colors.primary : props.theme.colors.gray100};
  }
`;

const QuickFilters = styled.div`
  display: flex;
  gap: ${props => props.theme.spacing.sm};
  flex-wrap: wrap;
`;

const QuickFilterButton = styled.button`
  background: ${props => props.active ? props.theme.colors.primary : 'white'};
  color: ${props => props.active ? 'white' : props.theme.colors.text};
  border: 2px solid ${props => props.active ? props.theme.colors.primary : props.theme.colors.gray300};
  padding: ${props => props.theme.spacing.sm} ${props => props.theme.spacing.md};
  border-radius: ${props => props.theme.borderRadius.full};
  cursor: pointer;
  transition: all 0.3s ease;
  font-weight: 500;
  display: flex;
  align-items: center;
  gap: ${props => props.theme.spacing.xs};
  
  &:hover {
    border-color: ${props => props.theme.colors.primary};
    background: ${props => props.active ? props.theme.colors.primary : props.theme.colors.gray50};
  }
`;

const MainContent = styled.div`
  max-width: 1400px;
  margin: 0 auto;
  padding: ${props => props.theme.spacing.xl} ${props => props.theme.spacing.lg};
`;

const ResultsHeader = styled.div`
  display: flex;
  justify-content: space-between;
  align-items: center;
  margin-bottom: ${props => props.theme.spacing.xl};
  flex-wrap: wrap;
  gap: ${props => props.theme.spacing.md};
`;

const ResultsCount = styled.div`
  font-size: 1.1rem;
  color: ${props => props.theme.colors.textLight};
  
  span {
    font-weight: 600;
    color: ${props => props.theme.colors.text};
  }
`;

const Gallery = styled.div`
  display: grid;
  grid-template-columns: ${props => 
    props.view === 'grid' 
      ? 'repeat(auto-fill, minmax(280px, 1fr))' 
      : '1fr'
  };
  gap: ${props => props.theme.spacing.xl};
`;

const ArtworkCard = styled(motion.div)`
  background: white;
  border-radius: ${props => props.theme.borderRadius.xl};
  overflow: hidden;
  box-shadow: ${props => props.theme.shadows.md};
  cursor: pointer;
  transition: all 0.3s ease;
  display: ${props => props.view === 'list' ? 'flex' : 'block'};
  
  &:hover {
    transform: ${props => props.view === 'grid' ? 'translateY(-8px)' : 'translateX(4px)'};
    box-shadow: ${props => props.theme.shadows.xl};
  }
`;

const ArtworkImage = styled.img`
  width: ${props => props.view === 'list' ? '200px' : '100%'};
  height: ${props => props.view === 'list' ? '150px' : '300px'};
  object-fit: cover;
`;

const ArtworkInfo = styled.div`
  padding: ${props => props.theme.spacing.lg};
  flex: ${props => props.view === 'list' ? '1' : 'initial'};
`;

const ArtworkTitle = styled.h3`
  font-size: 1.1rem;
  font-weight: 600;
  color: ${props => props.theme.colors.text};
  margin-bottom: ${props => props.theme.spacing.xs};
  display: -webkit-box;
  -webkit-line-clamp: ${props => props.view === 'list' ? '1' : '2'};
  -webkit-box-orient: vertical;
  overflow: hidden;
`;

const ArtworkArtist = styled.p`
  font-size: 1rem;
  color: ${props => props.theme.colors.primary};
  margin-bottom: ${props => props.theme.spacing.sm};
`;

const ArtworkMeta = styled.div`
  font-size: 0.9rem;
  color: ${props => props.theme.colors.textMuted};
  display: flex;
  gap: ${props => props.theme.spacing.md};
  flex-wrap: wrap;
`;

const LoadingState = styled.div`
  display: flex;
  justify-content: center;
  align-items: center;
  height: 400px;
  font-size: 1.2rem;
  color: ${props => props.theme.colors.textMuted};
`;

const EmptyState = styled.div`
  text-align: center;
  padding: ${props => props.theme.spacing['3xl']};
`;

const EmptyStateTitle = styled.h2`
  font-size: 1.8rem;
  color: ${props => props.theme.colors.text};
  margin-bottom: ${props => props.theme.spacing.md};
`;

const EmptyStateText = styled.p`
  font-size: 1.1rem;
  color: ${props => props.theme.colors.textLight};
`;

const LoadMoreButton = styled.button`
  display: block;
  margin: ${props => props.theme.spacing['3xl']} auto;
  background: ${props => props.theme.colors.primary};
  color: white;
  border: none;
  padding: ${props => props.theme.spacing.md} ${props => props.theme.spacing.xl};
  border-radius: ${props => props.theme.borderRadius.lg};
  font-size: 1rem;
  font-weight: 600;
  cursor: pointer;
  transition: all 0.3s ease;
  
  &:hover {
    transform: scale(1.05);
    box-shadow: 0 4px 15px rgba(0, 0, 0, 0.2);
  }
  
  &:disabled {
    opacity: 0.5;
    cursor: not-allowed;
  }
`;

const API_BASE_URL = process.env.REACT_APP_API_BASE_URL || 'http://localhost:8000';

const Explore = () => {
  const navigate = useNavigate();
  const [artworks, setArtworks] = useState([]);
  const [loading, setLoading] = useState(true);
  const [loadingMore, setLoadingMore] = useState(false);
  const [searchQuery, setSearchQuery] = useState('');
  const [viewMode, setViewMode] = useState('grid');
  const [quickFilter, setQuickFilter] = useState('all');
  const [totalCount, setTotalCount] = useState(0);
  const [hasMore, setHasMore] = useState(true);
  const [page, setPage] = useState(1);

  useEffect(() => {
    loadArtworks();
  }, [searchQuery, quickFilter]);

  const loadArtworks = async (append = false) => {
    try {
      if (!append) {
        setLoading(true);
        setPage(1);
      } else {
        setLoadingMore(true);
      }

      // Apply quick filters
      let styleFilter = '';
      let periodFilter = '';
      
      if (quickFilter === 'paintings') {
        styleFilter = 'painting';
      } else if (quickFilter === 'sculptures') {
        styleFilter = 'sculpture';
      } else if (quickFilter === 'modern') {
        periodFilter = 'modern';
      } else if (quickFilter === 'renaissance') {
        periodFilter = 'renaissance';
      }

      const response = await axios.get(`${API_BASE_URL}/api/artworks/search`, {
        params: {
          q: searchQuery,
          style: styleFilter,
          period: periodFilter,
          limit: 20,
          offset: append ? page * 20 : 0
        }
      });

      const newArtworks = response.data.artworks || [];
      
      if (append) {
        setArtworks(prev => [...prev, ...newArtworks]);
        setPage(prev => prev + 1);
      } else {
        setArtworks(newArtworks);
      }
      
      setTotalCount(response.data.total_count || newArtworks.length);
      setHasMore(newArtworks.length === 20);
      
    } catch (error) {
      console.error('Error loading artworks:', error);
      setArtworks([]);
    } finally {
      setLoading(false);
      setLoadingMore(false);
    }
  };

  const handleSearch = (e) => {
    e.preventDefault();
    loadArtworks();
  };

  const handleArtworkClick = (artwork) => {
    navigate(`/artwork/${artwork.id}`, { 
      state: { artwork, from: 'explore' } 
    });
  };

  return (
    <Container>
      <Header>
        <HeaderContent>
          <Title>Explore the Collection</Title>
          <Subtitle>
            Browse thousands of artworks from the National Gallery of Art
          </Subtitle>
          
          <SearchSection>
            <SearchBar>
              <SearchIcon size={20} />
              <SearchInput
                type="text"
                placeholder="Search by artwork, artist, style, or keyword..."
                value={searchQuery}
                onChange={(e) => setSearchQuery(e.target.value)}
                onKeyPress={(e) => e.key === 'Enter' && handleSearch(e)}
              />
            </SearchBar>
            <ViewToggle>
              <ViewButton 
                active={viewMode === 'grid'} 
                onClick={() => setViewMode('grid')}
              >
                <Grid size={20} />
              </ViewButton>
              <ViewButton 
                active={viewMode === 'list'} 
                onClick={() => setViewMode('list')}
              >
                <List size={20} />
              </ViewButton>
            </ViewToggle>
          </SearchSection>

          <QuickFilters>
            <QuickFilterButton
              active={quickFilter === 'all'}
              onClick={() => setQuickFilter('all')}
            >
              <Star size={16} />
              All Artworks
            </QuickFilterButton>
            <QuickFilterButton
              active={quickFilter === 'paintings'}
              onClick={() => setQuickFilter('paintings')}
            >
              <Palette size={16} />
              Paintings
            </QuickFilterButton>
            <QuickFilterButton
              active={quickFilter === 'sculptures'}
              onClick={() => setQuickFilter('sculptures')}
            >
              <Tag size={16} />
              Sculptures
            </QuickFilterButton>
            <QuickFilterButton
              active={quickFilter === 'modern'}
              onClick={() => setQuickFilter('modern')}
            >
              <Clock size={16} />
              Modern Art
            </QuickFilterButton>
            <QuickFilterButton
              active={quickFilter === 'renaissance'}
              onClick={() => setQuickFilter('renaissance')}
            >
              <Calendar size={16} />
              Renaissance
            </QuickFilterButton>
          </QuickFilters>
        </HeaderContent>
      </Header>

      <MainContent>
        <ResultsHeader>
          <ResultsCount>
            Showing <span>{artworks.length}</span> artworks
            {totalCount > artworks.length && ` of ${totalCount}`}
          </ResultsCount>
        </ResultsHeader>

        {loading ? (
          <LoadingState>Loading artworks...</LoadingState>
        ) : artworks.length === 0 ? (
          <EmptyState>
            <EmptyStateTitle>No artworks found</EmptyStateTitle>
            <EmptyStateText>
              Try adjusting your search to find more artworks
            </EmptyStateText>
          </EmptyState>
        ) : (
          <>
            <Gallery view={viewMode}>
              <AnimatePresence>
                {artworks.map((artwork, index) => (
                  <ArtworkCard
                    key={artwork.id || index}
                    view={viewMode}
                    initial={{ opacity: 0, y: 20 }}
                    animate={{ opacity: 1, y: 0 }}
                    transition={{ delay: index * 0.05 }}
                    onClick={() => handleArtworkClick(artwork)}
                  >
                    <ArtworkImage 
                      view={viewMode}
                      src={artwork.image_url || artwork.thumbnail_url || '/api/placeholder/280/300'} 
                      alt={artwork.title}
                    />
                    <ArtworkInfo view={viewMode}>
                      <ArtworkTitle view={viewMode}>{artwork.title}</ArtworkTitle>
                      <ArtworkArtist>{artwork.artist_name || 'Unknown Artist'}</ArtworkArtist>
                      <ArtworkMeta>
                        {artwork.creation_date && <span>{artwork.creation_date}</span>}
                        {artwork.medium && <span>{artwork.medium}</span>}
                        {artwork.classification && <span>{artwork.classification}</span>}
                      </ArtworkMeta>
                    </ArtworkInfo>
                  </ArtworkCard>
                ))}
              </AnimatePresence>
            </Gallery>

            {hasMore && (
              <LoadMoreButton 
                onClick={() => loadArtworks(true)} 
                disabled={loadingMore}
              >
                {loadingMore ? 'Loading...' : 'Load More'}
              </LoadMoreButton>
            )}
          </>
        )}
      </MainContent>
    </Container>
  );
};

export default Explore;
