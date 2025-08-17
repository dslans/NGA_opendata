import React, { useState, useEffect } from 'react';
import { useParams, useNavigate } from 'react-router-dom';
import styled from 'styled-components';
import axios from 'axios';
import { motion, AnimatePresence } from 'framer-motion';
import { ArrowLeft, Trash2, Info, Download, Share2 } from 'lucide-react';

const Container = styled.div`
  min-height: 100vh;
  background: ${props => props.theme.colors.background};
  padding: ${props => props.theme.spacing.xl} ${props => props.theme.spacing.md};
`;

const Header = styled.div`
  max-width: 1200px;
  margin: 0 auto;
  margin-bottom: ${props => props.theme.spacing['2xl']};
  display: flex;
  align-items: center;
  gap: ${props => props.theme.spacing.lg};
`;

const BackButton = styled.button`
  background: white;
  border: 2px solid ${props => props.theme.colors.border};
  border-radius: ${props => props.theme.borderRadius.lg};
  padding: ${props => props.theme.spacing.sm};
  cursor: pointer;
  transition: all 0.3s ease;
  display: flex;
  align-items: center;
  justify-content: center;
  
  &:hover {
    transform: scale(1.05);
    border-color: ${props => props.theme.colors.primary};
    color: ${props => props.theme.colors.primary};
  }
`;

const Title = styled.h1`
  font-size: 2.5rem;
  font-weight: 700;
  color: ${props => props.theme.colors.text};
  flex: 1;
`;

const Stats = styled.div`
  background: white;
  padding: ${props => props.theme.spacing.md} ${props => props.theme.spacing.lg};
  border-radius: ${props => props.theme.borderRadius.lg};
  box-shadow: ${props => props.theme.shadows.sm};
  font-size: 1.1rem;
  color: ${props => props.theme.colors.textLight};
`;

const FilterBar = styled.div`
  max-width: 1200px;
  margin: 0 auto;
  margin-bottom: ${props => props.theme.spacing.xl};
  display: flex;
  gap: ${props => props.theme.spacing.md};
  flex-wrap: wrap;
`;

const FilterButton = styled.button`
  background: ${props => props.active ? props.theme.colors.primary : 'white'};
  color: ${props => props.active ? 'white' : props.theme.colors.text};
  border: 2px solid ${props => props.active ? props.theme.colors.primary : props.theme.colors.border};
  padding: ${props => props.theme.spacing.sm} ${props => props.theme.spacing.md};
  border-radius: ${props => props.theme.borderRadius.full};
  cursor: pointer;
  transition: all 0.3s ease;
  font-weight: 500;
  
  &:hover {
    transform: scale(1.05);
    border-color: ${props => props.theme.colors.primary};
  }
`;

const Gallery = styled.div`
  max-width: 1200px;
  margin: 0 auto;
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(280px, 1fr));
  gap: ${props => props.theme.spacing.xl};
`;

const ArtworkCard = styled(motion.div)`
  background: white;
  border-radius: ${props => props.theme.borderRadius.xl};
  overflow: hidden;
  box-shadow: ${props => props.theme.shadows.md};
  cursor: pointer;
  transition: all 0.3s ease;
  position: relative;
  
  &:hover {
    transform: translateY(-8px);
    box-shadow: ${props => props.theme.shadows.xl};
    
    .overlay {
      opacity: 1;
    }
  }
`;

const ArtworkImage = styled.img`
  width: 100%;
  height: 350px;
  object-fit: cover;
`;

const ArtworkOverlay = styled.div`
  position: absolute;
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  background: linear-gradient(to bottom, transparent, rgba(0, 0, 0, 0.8));
  opacity: 0;
  transition: opacity 0.3s ease;
  display: flex;
  flex-direction: column;
  justify-content: flex-end;
  padding: ${props => props.theme.spacing.lg};
`;

const OverlayActions = styled.div`
  position: absolute;
  top: ${props => props.theme.spacing.md};
  right: ${props => props.theme.spacing.md};
  display: flex;
  gap: ${props => props.theme.spacing.sm};
`;

const ActionIcon = styled.button`
  background: rgba(255, 255, 255, 0.9);
  border: none;
  border-radius: 50%;
  width: 40px;
  height: 40px;
  display: flex;
  align-items: center;
  justify-content: center;
  cursor: pointer;
  transition: all 0.3s ease;
  
  &:hover {
    background: white;
    transform: scale(1.1);
  }
  
  &.delete {
    color: #ef4444;
    
    &:hover {
      background: #ef4444;
      color: white;
    }
  }
`;

const ArtworkInfo = styled.div`
  padding: ${props => props.theme.spacing.lg};
`;

const ArtworkTitle = styled.h3`
  font-size: 1.2rem;
  font-weight: 600;
  color: ${props => props.theme.colors.text};
  margin-bottom: ${props => props.theme.spacing.xs};
  display: -webkit-box;
  -webkit-line-clamp: 2;
  -webkit-box-orient: vertical;
  overflow: hidden;
`;

const ArtworkArtist = styled.p`
  font-size: 1rem;
  color: ${props => props.theme.colors.textLight};
  margin-bottom: ${props => props.theme.spacing.sm};
`;

const ArtworkMeta = styled.div`
  font-size: 0.9rem;
  color: ${props => props.theme.colors.textMuted};
  display: flex;
  gap: ${props => props.theme.spacing.md};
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
  display: flex;
  flex-direction: column;
  align-items: center;
  justify-content: center;
  height: 400px;
  text-align: center;
  color: ${props => props.theme.colors.textMuted};
`;

const EmptyStateTitle = styled.h2`
  font-size: 1.8rem;
  color: ${props => props.theme.colors.text};
  margin-bottom: ${props => props.theme.spacing.md};
`;

const EmptyStateText = styled.p`
  font-size: 1.1rem;
  margin-bottom: ${props => props.theme.spacing.xl};
`;

const DiscoverButton = styled.button`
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
`;

const Modal = styled(motion.div)`
  position: fixed;
  top: 0;
  left: 0;
  right: 0;
  bottom: 0;
  background: rgba(0, 0, 0, 0.8);
  display: flex;
  align-items: center;
  justify-content: center;
  z-index: 1000;
  padding: ${props => props.theme.spacing.xl};
`;

const ModalContent = styled(motion.div)`
  background: white;
  border-radius: ${props => props.theme.borderRadius.xl};
  max-width: 500px;
  width: 100%;
  padding: ${props => props.theme.spacing['2xl']};
  text-align: center;
`;

const ModalTitle = styled.h2`
  font-size: 1.5rem;
  color: ${props => props.theme.colors.text};
  margin-bottom: ${props => props.theme.spacing.lg};
`;

const ModalText = styled.p`
  color: ${props => props.theme.colors.textLight};
  margin-bottom: ${props => props.theme.spacing.xl};
`;

const ModalActions = styled.div`
  display: flex;
  gap: ${props => props.theme.spacing.md};
  justify-content: center;
`;

const ModalButton = styled.button`
  padding: ${props => props.theme.spacing.sm} ${props => props.theme.spacing.lg};
  border-radius: ${props => props.theme.borderRadius.lg};
  border: none;
  font-weight: 600;
  cursor: pointer;
  transition: all 0.3s ease;
  
  &.cancel {
    background: ${props => props.theme.colors.backgroundLight};
    color: ${props => props.theme.colors.text};
    
    &:hover {
      background: ${props => props.theme.colors.border};
    }
  }
  
  &.confirm {
    background: #ef4444;
    color: white;
    
    &:hover {
      background: #dc2626;
    }
  }
`;

const API_BASE_URL = process.env.REACT_APP_API_BASE_URL || 'http://localhost:8000';

const SavedArtworks = () => {
  const { sessionId } = useParams();
  const navigate = useNavigate();
  const [savedArtworks, setSavedArtworks] = useState([]);
  const [filteredArtworks, setFilteredArtworks] = useState([]);
  const [loading, setLoading] = useState(true);
  const [selectedFilter, setSelectedFilter] = useState('all');
  const [deleteModal, setDeleteModal] = useState(null);
  const [classifications, setClassifications] = useState([]);

  useEffect(() => {
    if (sessionId) {
      loadSavedArtworks();
    }
  }, [sessionId]);

  useEffect(() => {
    filterArtworks();
  }, [selectedFilter, savedArtworks]);

  const loadSavedArtworks = async () => {
    try {
      setLoading(true);
      const response = await axios.get(`${API_BASE_URL}/api/saved-artworks/${sessionId}`);
      const artworks = response.data.artworks || [];
      setSavedArtworks(artworks);
      
      // Extract unique classifications
      const uniqueClassifications = [...new Set(artworks.map(a => a.classification).filter(Boolean))];
      setClassifications(uniqueClassifications);
    } catch (error) {
      console.error('Error loading saved artworks:', error);
      setSavedArtworks([]);
    } finally {
      setLoading(false);
    }
  };

  const filterArtworks = () => {
    if (selectedFilter === 'all') {
      setFilteredArtworks(savedArtworks);
    } else {
      setFilteredArtworks(savedArtworks.filter(a => a.classification === selectedFilter));
    }
  };

  const handleDelete = async (artworkId) => {
    try {
      await axios.delete(`${API_BASE_URL}/api/saved-artworks/${sessionId}/${artworkId}`);
      setSavedArtworks(prev => prev.filter(a => a.artwork_id !== artworkId));
      setDeleteModal(null);
    } catch (error) {
      console.error('Error deleting artwork:', error);
    }
  };

  const handleArtworkClick = (artwork) => {
    navigate(`/artwork/${artwork.artwork_id}`, { 
      state: { artwork, sessionId, fromSaved: true } 
    });
  };

  const handleShare = async () => {
    const shareUrl = `${window.location.origin}/collection/${sessionId}`;
    
    if (navigator.share) {
      try {
        await navigator.share({
          title: 'My Art Collection',
          text: 'Check out my curated art collection!',
          url: shareUrl
        });
      } catch (error) {
        console.log('Error sharing:', error);
      }
    } else {
      // Fallback to copying to clipboard
      navigator.clipboard.writeText(shareUrl);
      alert('Collection link copied to clipboard!');
    }
  };

  const handleDownload = async (artwork) => {
    // Create a download link
    const link = document.createElement('a');
    link.href = artwork.image_url;
    link.download = `${artwork.title || 'artwork'}.jpg`;
    link.target = '_blank';
    document.body.appendChild(link);
    link.click();
    document.body.removeChild(link);
  };

  if (loading) {
    return (
      <Container>
        <LoadingState>Loading your collection...</LoadingState>
      </Container>
    );
  }

  return (
    <Container>
      <Header>
        <BackButton onClick={() => navigate('/discover')}>
          <ArrowLeft size={24} />
        </BackButton>
        <Title>My Collection</Title>
        <Stats>{savedArtworks.length} artworks saved</Stats>
      </Header>

      {savedArtworks.length > 0 ? (
        <>
          <FilterBar>
            <FilterButton 
              active={selectedFilter === 'all'} 
              onClick={() => setSelectedFilter('all')}
            >
              All Artworks
            </FilterButton>
            {classifications.map(classification => (
              <FilterButton
                key={classification}
                active={selectedFilter === classification}
                onClick={() => setSelectedFilter(classification)}
              >
                {classification}
              </FilterButton>
            ))}
          </FilterBar>

          <Gallery>
            <AnimatePresence>
              {filteredArtworks.map((artwork, index) => (
                <ArtworkCard
                  key={artwork.artwork_id}
                  initial={{ opacity: 0, y: 20 }}
                  animate={{ opacity: 1, y: 0 }}
                  exit={{ opacity: 0, scale: 0.9 }}
                  transition={{ delay: index * 0.05 }}
                  onClick={() => handleArtworkClick(artwork)}
                >
                  <ArtworkImage 
                    src={artwork.image_url || '/api/placeholder/280/350'} 
                    alt={artwork.title}
                  />
                  <ArtworkOverlay className="overlay">
                    <OverlayActions>
                      <ActionIcon onClick={(e) => {
                        e.stopPropagation();
                        handleDownload(artwork);
                      }}>
                        <Download size={18} />
                      </ActionIcon>
                      <ActionIcon onClick={(e) => {
                        e.stopPropagation();
                        handleShare();
                      }}>
                        <Share2 size={18} />
                      </ActionIcon>
                      <ActionIcon 
                        className="delete"
                        onClick={(e) => {
                          e.stopPropagation();
                          setDeleteModal(artwork);
                        }}
                      >
                        <Trash2 size={18} />
                      </ActionIcon>
                    </OverlayActions>
                  </ArtworkOverlay>
                  <ArtworkInfo>
                    <ArtworkTitle>{artwork.title}</ArtworkTitle>
                    <ArtworkArtist>{artwork.artist || 'Unknown Artist'}</ArtworkArtist>
                    <ArtworkMeta>
                      {artwork.creation_date && <span>{artwork.creation_date}</span>}
                      {artwork.medium && <span>{artwork.medium}</span>}
                    </ArtworkMeta>
                  </ArtworkInfo>
                </ArtworkCard>
              ))}
            </AnimatePresence>
          </Gallery>
        </>
      ) : (
        <EmptyState>
          <EmptyStateTitle>No saved artworks yet</EmptyStateTitle>
          <EmptyStateText>
            Start discovering art and save your favorites to build your personal collection
          </EmptyStateText>
          <DiscoverButton onClick={() => navigate('/discover')}>
            Start Discovering
          </DiscoverButton>
        </EmptyState>
      )}

      <AnimatePresence>
        {deleteModal && (
          <Modal
            initial={{ opacity: 0 }}
            animate={{ opacity: 1 }}
            exit={{ opacity: 0 }}
            onClick={() => setDeleteModal(null)}
          >
            <ModalContent
              initial={{ scale: 0.9 }}
              animate={{ scale: 1 }}
              onClick={(e) => e.stopPropagation()}
            >
              <ModalTitle>Remove from Collection?</ModalTitle>
              <ModalText>
                Are you sure you want to remove "{deleteModal.title}" from your collection?
              </ModalText>
              <ModalActions>
                <ModalButton className="cancel" onClick={() => setDeleteModal(null)}>
                  Cancel
                </ModalButton>
                <ModalButton 
                  className="confirm" 
                  onClick={() => handleDelete(deleteModal.artwork_id)}
                >
                  Remove
                </ModalButton>
              </ModalActions>
            </ModalContent>
          </Modal>
        )}
      </AnimatePresence>
    </Container>
  );
};

export default SavedArtworks;
